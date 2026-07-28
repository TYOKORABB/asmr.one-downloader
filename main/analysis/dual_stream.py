"""1 回の ffmpeg 実行から解析用 PCM と ASR 用 WAV を同時に取り出す層.

ネットワークが律速なので、音源のダウンロードは 1 作品につき 1 回に抑えたい。
そのため ffmpeg に 2 系統の出力を持たせ、
  - stdout      : 48kHz / stereo / s16le raw  → 音響解析へ逐次流す
  - 追加の fd   : 16kHz / mono   / WAV        → ASR 用にメモリへ貯める
とする。ASR 用は whisper-cli が stdin を読み切ってから処理を始める仕様のため、
どのみち全量が必要で、貯めても損はしない（1 時間音源で約 115MB）。
"""
from __future__ import annotations

import asyncio
import logging
import os
import threading
from collections.abc import AsyncIterator, Callable

from main.analysis.errors import DecodeError, ToolNotFoundError
from main.analysis.ffmpeg_stream import build_dual_args, resolve_ffmpeg

logger = logging.getLogger(__name__)

_STDERR_TAIL_BYTES = 8192
_STDOUT_READ_SIZE = 1 << 16

# ASR バッファの上限。16k/mono/16bit = 32KB/秒 なので既定 6 時間ぶん。
# 想定外に長い（or 壊れた）入力でメモリを食い潰さないための安全弁。
_DEFAULT_ASR_MAX_BYTES = 16_000 * 2 * 3600 * 6


class DualStream:
    """ffmpeg を 1 本起動し、解析用 PCM を yield しつつ ASR 用 WAV を貯める.

    使い方::

        ds = DualStream(source, sample_rate=48000, channels=2)
        chunks = await analyze_pcm_stream(ds.pcm(), ...)
        wav = ds.asr_wav          # 完走後に取得
    """

    def __init__(
        self,
        source: AsyncIterator[bytes],
        *,
        sample_rate: int,
        channels: int,
        asr_sample_rate: int = 16_000,
        asr_max_bytes: int = _DEFAULT_ASR_MAX_BYTES,
        timeout_sec: float = 7200.0,
        on_input_bytes: Callable[[int], None] | None = None,
    ) -> None:
        self._source = source
        self._sr = sample_rate
        self._ch = channels
        self._asr_sr = asr_sample_rate
        self._asr_max = asr_max_bytes
        self._timeout = timeout_sec
        self._on_input = on_input_bytes

        self.asr_wav: bytes = b""
        self.asr_truncated = False
        self.input_bytes = 0
        self.pcm_bytes = 0

    async def pcm(self) -> AsyncIterator[bytes]:  # noqa: C901 — 分岐は片付け処理が主
        """解析用 PCM(48k/stereo/s16le) を逐次 yield する."""
        ffmpeg = resolve_ffmpeg()
        r_fd, w_fd = os.pipe()
        args = build_dual_args(self._sr, self._ch, self._asr_sr, w_fd)

        asr_buf = bytearray()
        truncated = threading.Event()

        def read_asr() -> None:
            """追加 fd を専用スレッドで吸い続ける（詰まるとffmpegが停止する）."""
            try:
                with os.fdopen(r_fd, "rb", closefd=True) as f:
                    while True:
                        b = f.read(65536)
                        if not b:
                            break
                        if len(asr_buf) + len(b) > self._asr_max:
                            if not truncated.is_set():
                                truncated.set()
                                logger.warning(
                                    "ASR バッファが上限(%.1f GB)に達したため以降を切り捨てます",
                                    self._asr_max / 1024**3,
                                )
                            # 読み捨てて ffmpeg を止めない（止めると解析側も道連れになる）
                            continue
                        asr_buf.extend(b)
            except Exception as e:  # noqa: BLE001
                logger.warning("ASR ストリームの読み出しに失敗（ASRのみ諦める）: %s", e)

        asr_thread = threading.Thread(target=read_asr, name="ffmpeg-asr-reader", daemon=True)
        asr_thread.start()

        try:
            proc = await asyncio.create_subprocess_exec(
                ffmpeg, *args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                pass_fds=(w_fd,),
            )
        except FileNotFoundError as e:
            os.close(w_fd)
            raise ToolNotFoundError(f"ffmpeg を起動できません: {ffmpeg}") from e
        except Exception as e:  # noqa: BLE001
            os.close(w_fd)
            raise DecodeError(f"ffmpeg の起動に失敗: {type(e).__name__}: {e}") from e

        # 親側の書き込み端は閉じる。閉じ忘れると read_asr が EOF を受け取れない。
        os.close(w_fd)

        assert proc.stdin is not None and proc.stdout is not None and proc.stderr is not None
        stderr_tail = bytearray()
        feed_error: list[BaseException] = []

        async def feed() -> None:
            try:
                async for chunk in self._source:
                    if proc.returncode is not None:
                        break
                    proc.stdin.write(chunk)
                    await proc.stdin.drain()
                    self.input_bytes += len(chunk)
                    if self._on_input is not None:
                        self._on_input(len(chunk))
            except (BrokenPipeError, ConnectionResetError):
                logger.debug("ffmpeg stdin closed early")
            except BaseException as e:  # noqa: BLE001
                feed_error.append(e)
            finally:
                try:
                    if not proc.stdin.is_closing():
                        proc.stdin.close()
                except Exception:  # noqa: BLE001
                    pass

        async def drain_stderr() -> None:
            try:
                while True:
                    b = await proc.stderr.read(4096)
                    if not b:
                        break
                    stderr_tail.extend(b)
                    if len(stderr_tail) > _STDERR_TAIL_BYTES:
                        del stderr_tail[:-_STDERR_TAIL_BYTES]
            except Exception:  # noqa: BLE001
                pass

        feed_task = asyncio.create_task(feed(), name="ffmpeg-feed")
        err_task = asyncio.create_task(drain_stderr(), name="ffmpeg-stderr")

        loop = asyncio.get_running_loop()
        deadline = loop.time() + self._timeout
        try:
            while True:
                buf = await proc.stdout.read(_STDOUT_READ_SIZE)
                if not buf:
                    break
                if loop.time() > deadline:
                    raise DecodeError(f"ffmpeg がタイムアウトしました（{self._timeout:.0f}秒）")
                self.pcm_bytes += len(buf)
                yield buf

            await asyncio.wait_for(proc.wait(), timeout=60)
        except asyncio.TimeoutError as e:
            raise DecodeError("ffmpeg の終了待ちがタイムアウトしました") from e
        finally:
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
            # ffmpeg 終了後に fd が閉じ、read_asr が EOF を受けて抜ける
            asr_thread.join(timeout=30)
            self.asr_wav = bytes(asr_buf)
            self.asr_truncated = truncated.is_set()

        if feed_error:
            e = feed_error[0]
            raise DecodeError(f"入力ストリームが中断しました: {type(e).__name__}: {e}") from e

        if proc.returncode not in (0, None):
            tail = bytes(stderr_tail).decode("utf-8", errors="replace").strip()
            raise DecodeError(
                f"ffmpeg が異常終了しました (code={proc.returncode})"
                + (f": {tail[-500:]}" if tail else "")
            )

        if self.pcm_bytes == 0:
            tail = bytes(stderr_tail).decode("utf-8", errors="replace").strip()
            raise DecodeError(
                "ffmpeg が PCM を出力しませんでした（非対応フォーマット/破損の可能性）"
                + (f": {tail[-500:]}" if tail else "")
            )
