"""ffmpeg をパイプで駆動し、PCM をディスクに落とさず取り出す層.

このリポジトリの解析経路はディスク書き込みを避けるのが目的なので、
ffmpeg には -i pipe:0 / pipe:1 を使い、中間 WAV を作らない。

注意点(実装で踏みやすい罠):
  1. **stderr を並行して吸わないとデッドロックする**。ffmpeg は進捗を stderr に
     出し続けるため、放置するとパイプバッファが埋まって ffmpeg 側が書き込みで
     ブロックし、こちらは stdout 待ちで止まる。
  2. **stdin への書き込みも並行タスクにする**。stdout を読みながらでないと同様に詰まる。
  3. ffmpeg の実体は PATH に頼らず**絶対パスで解決**する。cron の PATH には
     ~/.local/bin が含まれず、本番だけ落ちる事故が portal 側で実際に起きている。
"""
from __future__ import annotations

import asyncio
import logging
import os
import shutil
from collections.abc import AsyncIterator, Callable
from pathlib import Path

from main.analysis.errors import DecodeError, ToolNotFoundError

logger = logging.getLogger(__name__)

# stderr は末尾のみ保持（エラー診断に十分で、メモリを食わない量）
_STDERR_TAIL_BYTES = 8192
_STDOUT_READ_SIZE = 1 << 16  # 64KB

_ffmpeg_cache: str | None = None


def resolve_ffmpeg() -> str:
    """ffmpeg の絶対パスを解決する.

    portal の _find_ffmpeg と同じ順序:
      shutil.which -> imageio_ffmpeg -> ~/.local/bin/ffmpeg
    PATH に依存しないことが目的なので、which が失敗しても諦めない。
    """
    global _ffmpeg_cache
    if _ffmpeg_cache:
        return _ffmpeg_cache

    env = os.getenv("FFMPEG_BIN")
    if env and Path(env).is_file() and os.access(env, os.X_OK):
        _ffmpeg_cache = env
        return env

    found = shutil.which("ffmpeg")
    if found:
        _ffmpeg_cache = found
        return found

    try:
        import imageio_ffmpeg

        exe = imageio_ffmpeg.get_ffmpeg_exe()
        if exe and Path(exe).is_file():
            _ffmpeg_cache = exe
            return exe
    except Exception:  # noqa: BLE001 — 未導入なら次の候補へ
        pass

    fallback = Path.home() / ".local" / "bin" / "ffmpeg"
    if fallback.is_file() and os.access(fallback, os.X_OK):
        _ffmpeg_cache = str(fallback)
        return str(fallback)

    raise ToolNotFoundError(
        "ffmpeg が見つかりません。PATH ではなく絶対パスで解決しています。"
        " FFMPEG_BIN を設定するか ~/.local/bin/ffmpeg を用意してください。"
    )


def build_pcm_args(sample_rate: int, channels: int) -> list[str]:
    """s16le PCM を stdout へ出す ffmpeg 引数を組み立てる."""
    return [
        "-hide_banner",
        "-nostdin",
        "-loglevel", "error",
        "-i", "pipe:0",
        "-map", "0:a:0",          # 音声の第1ストリームのみ（映像付き入力への保険）
        "-vn",
        "-ar", str(sample_rate),
        "-ac", str(channels),
        "-c:a", "pcm_s16le",
        "-f", "s16le",
        "pipe:1",
    ]


def build_dual_args(
    sample_rate: int, channels: int, asr_sample_rate: int, asr_fd: int
) -> list[str]:
    """解析用 PCM を stdout へ、ASR 用 WAV を追加 fd へ同時に出す引数.

    音源のダウンロードは 1 回で済ませたいので、1 プロセスから 2 系統を取り出す。
    ASR 側を WAV コンテナにするのは whisper-cli がヘッダからサンプル数を得るため
    （非シーク出力でも実バイト数で処理されることを実測で確認済み）。
    """
    return [
        "-hide_banner",
        "-nostdin",
        "-loglevel", "error",
        "-i", "pipe:0",
        # 解析用: 48k / stereo / s16le raw
        "-map", "0:a:0", "-vn",
        "-ar", str(sample_rate), "-ac", str(channels),
        "-c:a", "pcm_s16le", "-f", "s16le", "pipe:1",
        # ASR 用: 16k / mono / WAV
        "-map", "0:a:0", "-vn",
        "-ar", str(asr_sample_rate), "-ac", "1",
        "-c:a", "pcm_s16le", "-f", "wav", f"pipe:{asr_fd}",
    ]


async def stream_pcm(
    source: AsyncIterator[bytes],
    *,
    sample_rate: int,
    channels: int,
    timeout_sec: float = 3600.0,
    on_input_bytes: Callable[[int], None] | None = None,
) -> AsyncIterator[bytes]:
    """入力バイト列を ffmpeg に流し込み、s16le PCM を逐次 yield する.

    Parameters
    ----------
    source:
        圧縮音声のバイト列を返す非同期イテレータ（aiohttp のレスポンス等）。
    sample_rate, channels:
        出力 PCM の形式。portal の TARGET_SR / TARGET_CHANNELS を渡すこと。
    timeout_sec:
        全体のタイムアウト。超過時は ffmpeg を kill して DecodeError。
    on_input_bytes:
        入力を1チャンク書き込むたびに呼ばれる（進捗表示用）。

    Raises
    ------
    DecodeError: ffmpeg の起動失敗・異常終了・タイムアウト。
    """
    ffmpeg = resolve_ffmpeg()
    args = build_pcm_args(sample_rate, channels)

    try:
        proc = await asyncio.create_subprocess_exec(
            ffmpeg, *args,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as e:
        raise ToolNotFoundError(f"ffmpeg を起動できません: {ffmpeg}") from e
    except Exception as e:  # noqa: BLE001
        raise DecodeError(f"ffmpeg の起動に失敗: {type(e).__name__}: {e}") from e

    assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None

    stderr_tail = bytearray()
    # 入力側が途中で切れた場合の理由を保持（ffmpeg の終了コードより有用なことが多い）
    feed_error: list[BaseException] = []

    async def feed() -> None:
        """入力を stdin へ流す。stdout 読み出しと並行に動かす必要がある。"""
        try:
            async for chunk in source:
                if proc.returncode is not None:
                    break
                proc.stdin.write(chunk)
                await proc.stdin.drain()
                if on_input_bytes is not None:
                    on_input_bytes(len(chunk))
        except (BrokenPipeError, ConnectionResetError):
            # ffmpeg が先に終了した場合。stdout 側の結果を優先するので握る。
            logger.debug("ffmpeg stdin closed early")
        except BaseException as e:  # noqa: BLE001 — 後で呼び出し側へ伝えるため保持
            feed_error.append(e)
        finally:
            try:
                if proc.stdin is not None and not proc.stdin.is_closing():
                    proc.stdin.close()
            except Exception:  # noqa: BLE001
                pass

    async def drain_stderr() -> None:
        """stderr を吸い続ける（詰まり防止）。末尾だけ残す。"""
        try:
            while True:
                buf = await proc.stderr.read(4096)
                if not buf:
                    break
                stderr_tail.extend(buf)
                if len(stderr_tail) > _STDERR_TAIL_BYTES:
                    del stderr_tail[:-_STDERR_TAIL_BYTES]
        except Exception:  # noqa: BLE001
            pass

    feed_task = asyncio.create_task(feed(), name="ffmpeg-feed")
    err_task = asyncio.create_task(drain_stderr(), name="ffmpeg-stderr")

    produced = 0
    try:
        async def _pump() -> AsyncIterator[bytes]:
            nonlocal produced
            while True:
                buf = await proc.stdout.read(_STDOUT_READ_SIZE)
                if not buf:
                    return
                produced += len(buf)
                yield buf

        # タイムアウトは全体に掛ける（1チャンクごとではなく総時間）
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout_sec
        async for buf in _pump():
            if loop.time() > deadline:
                raise DecodeError(f"ffmpeg がタイムアウトしました（{timeout_sec:.0f}秒）")
            yield buf

        await asyncio.wait_for(proc.wait(), timeout=60)

    except asyncio.TimeoutError as e:
        raise DecodeError("ffmpeg の終了待ちがタイムアウトしました") from e
    finally:
        # 例外経路でもプロセスと補助タスクを必ず片付ける
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=10)
            except Exception:  # noqa: BLE001
                pass
        for t in (feed_task, err_task):
            if not t.done():
                t.cancel()
        await asyncio.gather(feed_task, err_task, return_exceptions=True)

    if feed_error:
        e = feed_error[0]
        raise DecodeError(f"入力ストリームが中断しました: {type(e).__name__}: {e}") from e

    if proc.returncode not in (0, None):
        tail = bytes(stderr_tail).decode("utf-8", errors="replace").strip()
        raise DecodeError(
            f"ffmpeg が異常終了しました (code={proc.returncode})"
            + (f": {tail[-500:]}" if tail else "")
        )

    if produced == 0:
        tail = bytes(stderr_tail).decode("utf-8", errors="replace").strip()
        raise DecodeError(
            "ffmpeg が PCM を1バイトも出力しませんでした（非対応フォーマット/破損の可能性）"
            + (f": {tail[-500:]}" if tail else "")
        )
