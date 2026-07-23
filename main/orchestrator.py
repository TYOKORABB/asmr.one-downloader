import os
import re
import sys
import time
import urllib.parse
import asyncio
import logging
import aiofiles
from pathlib import Path
from datetime import datetime
from typing import List, Any

from rich.progress import Progress, TaskID
from main.progress import ProgressReporter

from main.constants import CHUNK_SIZE
from main.models import WorkMetadata, TrackItem, SessionStats
from main.config import ConfigManager
from main.db import LibraryVault
from main.network import NetworkKernel
from main.audio import AudioProcessor


class Orchestrator:
    """Orchestrates download operations and file management."""
    def __init__(self, kernel: NetworkKernel, config: ConfigManager, db: LibraryVault):
        self.kernel = kernel
        self.config = config
        self.db = db
        self.stats = SessionStats()
        self.sem = asyncio.Semaphore(config.max_concurrent)
        self.logs: List[str] = []  # UI logs
        self._tokens = 0.0
        self._last_token_update = time.time()
        self._token_lock = asyncio.Lock()
        self.transcriber = None

    async def _consume_bandwidth(self, chunk_size: int) -> None:
        """Global token-bucket bandwidth throttler."""
        limit_bytes_per_sec = self.config.bandwidth_limit_mbps * 1024 * 1024
        if limit_bytes_per_sec <= 0:
            return

        # Compute sleep time under the lock, but sleep OUTSIDE it
        # so other concurrent downloads are not blocked during the wait.
        async with self._token_lock:
            now = time.time()
            elapsed = now - self._last_token_update
            self._tokens = min(
                self._tokens + elapsed * limit_bytes_per_sec,
                limit_bytes_per_sec
            )
            self._last_token_update = now
            sleep_time = max(0.0, (chunk_size - self._tokens) / limit_bytes_per_sec)
            self._tokens = max(0.0, self._tokens - chunk_size)

        if sleep_time > 0:
            await asyncio.sleep(sleep_time)

    def log_ui(self, msg: str) -> None:
        """Add a log message to UI display."""
        timestamp = datetime.now().strftime('%H:%M:%S')
        self.logs.append(f"[{timestamp}] {msg}")
        if len(self.logs) > 10:
            self.logs.pop(0)

    @staticmethod
    def sanitize(name: str) -> str:
        """Sanitize filename by removing invalid characters."""
        name = re.sub(r'[<>:"/\\|?*]', '_', name)
        name = re.sub(r'[\x00-\x1f]', '', name)
        return name.strip()[:200]

    def get_save_path(self, meta: WorkMetadata) -> Path:
        """Generate save path for a work based on template."""
        ctx = {
            "rj_id": meta.rj_id,
            "title": self.sanitize(meta.title),
            "circle": self.sanitize(meta.circle),
            "year": meta.release_date[:4] if meta.release_date else ""
        }
        
        try:
            folder = self.config.dir_template.format(**ctx)
        except KeyError:
            folder = f"{meta.rj_id} {self.sanitize(meta.title)}"
        
        return self.config.output_dir / folder

    def categorize_path(self, root: Path, filename: str, ftype: str) -> Path:
        """Categorize file into appropriate subdirectory."""
        if not self.config.sort_files:
            return root / filename
            
        ext = Path(filename).suffix.lower()
        
        if ftype == 'audio' or ext in ['.mp3', '.wav', '.flac', '.m4a', '.ogg']:
            return root / "Audio" / filename
        elif ftype == 'image' or ext in ['.jpg', '.jpeg', '.png', '.webp', '.gif']:
            return root / "Images" / filename
        elif ftype == 'text' or ext in ['.txt', '.pdf', '.doc', '.docx']:
            return root / "Text" / filename
        else:
            return root / "Other" / filename

    def parse_hierarchy(self, data: List[dict], root_path: Path, 
                       base_path: Path, level: int = 0) -> List[TrackItem]:
        """Parse hierarchical track data into TrackItem objects."""
        items = []
        
        for node in data:
            title = self.sanitize(node.get("title", "Unknown"))
            
            if node.get("type") == "folder":
                folder_item = TrackItem(
                    id="dir",
                    title=title,
                    type="folder",
                    url="",
                    size=0,
                    save_path=root_path / title,
                    level=level
                )
                children = node.get("children", [])
                folder_item.children = self.parse_hierarchy(
                    children, 
                    root_path / title, 
                    base_path, 
                    level + 1
                )
                items.append(folder_item)
                
            elif "mediaDownloadUrl" in node:
                if self.config.sort_files:
                    save_path = self.categorize_path(base_path, title, node.get("type", "file"))
                else:
                    save_path = root_path / title
                
                import yarl
                raw_url = node["mediaDownloadUrl"]
                
                track = TrackItem(
                    id=node.get("id", ""),
                    title=title,
                    type=node.get("type", "file"),
                    url=yarl.URL(raw_url, encoded=True),
                    size=node.get("size", 0),
                    save_path=save_path,
                    level=level
                )
                items.append(track)
                
        # Deduplicate identical files (by stem) using format_priority
        if self.config.format_priority:
            deduped = []
            file_groups = {}
            for item in items:
                if item.type == "folder":
                    deduped.append(item)
                else:
                    stem = Path(item.title).stem
                    file_groups.setdefault(stem, []).append(item)
            
            for stem, group in file_groups.items():
                if len(group) == 1:
                    deduped.append(group[0])
                else:
                    # Sort group by priority. If extension not in priority list, treat as lowest priority
                    def get_priority(it: TrackItem) -> int:
                        ext = Path(it.title).suffix.lstrip('.').lower()
                        try:
                            return self.config.format_priority.index(ext)
                        except ValueError:
                            return 999
                    group.sort(key=get_priority)
                    deduped.append(group[0])
                    
            items = deduped

        return items

    async def download_file(self, track: TrackItem, meta: WorkMetadata, 
                           prog: ProgressReporter, main_task: Any, cover: Path) -> None:
        """Stream audio and transcribe it in real-time."""
        if track.type != 'audio':
            self.stats.skipped += 1
            prog.update_task(main_task, advance=track.size)
            return

        if self.transcriber is None:
            from main.transcriber import Transcriber
            self.transcriber = Transcriber()

        path = track.save_path
        logging.debug(f"[{meta.rj_id}] Starting transcription loop for {track.title} -> {path}")
        
        # Add an individual progress task for this specific file
        file_task = prog.add_task(f"[cyan]Transcribing: {track.title[:30]}[/cyan]", total=track.size)

        for attempt in range(5):
            try:
                db_state = self.db.file_state_get(meta.rj_id, str(path) + "_transcribed")
                if db_state and db_state['status'] == 'completed':
                    if attempt == 0:
                        self.stats.skipped += 1
                        logging.debug(f"[{meta.rj_id}] File {track.title} already transcribed. Skipping.")
                    prog.update_task(main_task, advance=track.size)
                    prog.remove_task(file_task)
                    return

                async with self.sem:
                    async with await self.kernel.stream(track.url, {}) as resp:
                        if resp.status not in [200, 206]:
                            if attempt == 4:
                                self.stats.failed += 1
                                self.stats.failures.append((track.title, f"HTTP {resp.status}"))
                                msg = f"Failed: {track.title} (HTTP {resp.status})"
                                self.log_ui(f"[red]{msg}[/red]")
                                logging.error(msg)
                            continue
                        
                        await self.transcriber.transcribe_stream(
                            resp, path, meta.rj_id, track.title, prog, file_task, main_task
                        )
                
                self.db.file_state_update(meta.rj_id, str(path) + "_transcribed", track.size, track.size, 'completed')
                self.stats.success += 1
                prog.remove_task(file_task)
                return
                
            except Exception as e:
                logging.warning(f"Attempt {attempt+1}/5 failed for {track.title}: {e}")
                if attempt == 4:
                    self.stats.failed += 1
                    reason = f"{type(e).__name__}: {e}"
                    self.stats.failures.append((track.title, reason))
                    msg = f"Failed: {track.title} ({type(e).__name__})"
                    self.log_ui(f"[red]{msg}[/red]")
                    prog.remove_task(file_task)
                    return
                await asyncio.sleep(1)

    def generate_m3u_playlist(self, root_path: Path, meta: WorkMetadata) -> None:
        """Generate a .m3u playlist file for all downloaded audio tracks in the folder."""
        if not getattr(self.config, 'create_playlist', True) or not root_path.exists():
            return
        
        audio_exts = {'.mp3', '.flac', '.wav', '.m4a', '.ogg'}
        audio_files = []
        
        for file_path in root_path.rglob('*'):
            if file_path.is_file() and file_path.suffix.lower() in audio_exts:
                if not file_path.name.endswith('.tmp'):
                    try:
                        rel_path = file_path.relative_to(root_path)
                        audio_files.append(rel_path)
                    except ValueError:
                        pass
        
        if not audio_files:
            return
        
        audio_files.sort()
        playlist_path = root_path / "playlist.m3u"
        
        try:
            with open(playlist_path, 'w', encoding='utf-8') as f:
                f.write("#EXTM3U\n")
                for rel_p in audio_files:
                    f.write(f"#EXTINF:-1,{rel_p.stem}\n")
                    f.write(f"{str(rel_p)}\n")
            logging.debug(f"Generated playlist for {meta.rj_id} at {playlist_path}")
        except Exception as e:
            logging.warning(f"Failed to create playlist.m3u for {meta.rj_id}: {e}")
