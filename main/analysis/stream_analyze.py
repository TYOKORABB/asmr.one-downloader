"""PCM バイト列を 1 秒チャンクへ切り出し、portal の音響コアで解析する層.

portal の stream_and_analyze と等価な結果を、ファイルを介さずに得るのが目的。
コアの算出そのもの(extract_features_from_chunk)は portal から import した
同一コードを呼ぶため、アルゴリズム・パラメータの複製は発生しない。

portal 実装との差分は 2 点だけで、いずれも配管であって算出内容ではない:
  1. 入力が `sf.blocks(path)` ではなく バイト列イテレータ。
  2. 投入中のチャンク数に上限を設ける（portal は全チャンクを一括 submit するため
     長尺トラックで在庫がメモリに積み上がる。ストリーミングでは致命的になりうる）。
"""
from __future__ import annotations

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from concurrent.futures import ProcessPoolExecutor

import numpy as np

from main.analysis.errors import AnalyzeError

logger = logging.getLogger(__name__)

_BYTES_PER_SAMPLE = 2  # s16le
_INT16_FULL_SCALE = 32768.0  # libsndfile が PCM_16 を float 化する際と同じ係数

# 解析失敗チャンクの安全値。portal の stream_and_analyze と同一。
_SAFE_CHUNK = {"ZCR": 0.0, "IACC": 1.0, "Centroid": 0.0, "Sharpness": 0.0, "RMS": 0.0}

_pool: ProcessPoolExecutor | None = None
_pool_workers = 0


def _worker(y_left: np.ndarray, y_right: np.ndarray, sr: int) -> dict:
    """ProcessPool ワーカー。portal のコアをそのまま呼ぶ.

    import はワーカー内で行う（portal の _chunk_worker と同じ理由:
    spawn ブートストラップ中のトップレベル import を避ける）。
    """
    import sys
    from pathlib import Path

    # 子プロセスでは親の sys.path が引き継がれないことがあるため補う
    portal = os.getenv("_ASMR_PORTAL_DIR")
    if portal and portal not in sys.path and Path(portal).is_dir():
        sys.path.insert(0, portal)

    from asmr_core_logic import extract_features_from_chunk

    return extract_features_from_chunk(y_left, y_right, sr)


def get_pool(max_workers: int | None = None) -> ProcessPoolExecutor:
    """共有 ProcessPool を返す.

    **プール1個をプロセス全体で共有する**ことが重要。トラックごとにプールを作ると
    「並列トラック数 × ワーカー数」でプロセスが増え、portal 側で実際に起きた
    over-subscription ハング（4本×16=64プロセスで約69分フリーズ）を再現する。
    共有すれば総プロセス数は max_workers を超えない。

    **起動方式は forkserver を使う**。既定の fork には次の 2 つの問題があり、
    どちらも実際にデッドロックを起こした:
      1. fork は CLOEXEC を無視して**全ファイルディスクリプタを複製する**。
         ffmpeg 用パイプの書き込み端がワーカーに残り、ffmpeg 終了後も EOF が
         届かず、ASR ストリームの読み出しが永久にブロックする。
      2. スレッドが動いている最中の fork は、子プロセスがロック済みの
         ミューテックスを引き継いで停止しうる。
    forkserver は「パイプを作る前に起動した、スレッドの無い親」から fork するため
    どちらも起こらない。warmup_pool() で**ストリーム開始前に**起動しておくこと。
    """
    global _pool, _pool_workers
    if _pool is None:
        import multiprocessing as mp

        cpu = os.cpu_count() or 4
        env = os.getenv("ASMR_ANALYZE_WORKERS")
        if max_workers is None and env:
            try:
                max_workers = int(env)
            except ValueError:
                logger.warning("ASMR_ANALYZE_WORKERS が数値ではありません: %r", env)
        _pool_workers = max(1, min(max_workers or cpu, cpu))

        try:
            ctx = mp.get_context("forkserver")
        except ValueError:  # プラットフォームが未対応なら spawn へ（fork は使わない）
            ctx = mp.get_context("spawn")

        _pool = ProcessPoolExecutor(max_workers=_pool_workers, mp_context=ctx)

        # 正常終了時に必ずワーカーを片付ける。これが無いと、親が落ちたときに
        # ワーカー(1体あたり約 290MB)が孤児として残り、実際に 17 体 = 約 4.9GB が
        # 居座った。SIGKILL は捕捉できないが、通常終了と例外終了はこれで塞げる。
        import atexit

        atexit.register(shutdown_pool)

        logger.info(
            "解析プールを起動: workers=%d (cpu=%d, start=%s)",
            _pool_workers, cpu, ctx.get_start_method(),
        )
    return _pool


def warmup_pool(max_workers: int | None = None) -> None:
    """ワーカーを事前に起動しておく.

    パイプやスレッドを作る**前に**呼ぶこと。遅延生成のままだとストリーミング中に
    forkserver が起動し、その時点の fd 状態を引き継いでしまう。
    """
    pool = get_pool(max_workers)
    try:
        # 実際に 1 タスク流してワーカーの起動と import を済ませる
        pool.submit(_noop).result(timeout=120)
    except Exception as e:  # noqa: BLE001
        logger.warning("解析プールのウォームアップに失敗（続行）: %s", e)


def _noop() -> bool:
    """ウォームアップ用。ワーカー側で portal のコアまで import しておく."""
    try:
        import sys
        from pathlib import Path

        portal = os.getenv("_ASMR_PORTAL_DIR")
        if portal and portal not in sys.path and Path(portal).is_dir():
            sys.path.insert(0, portal)
        import asmr_core_logic  # noqa: F401
    except Exception:  # noqa: BLE001 — 本番タスク側でも再度 import するので致命ではない
        return False
    return True


def shutdown_pool() -> None:
    """共有プールを片付ける（プロセス終了時に呼ぶ）."""
    global _pool, _pool_workers
    if _pool is not None:
        try:
            _pool.shutdown(wait=True, cancel_futures=True)
        except Exception:  # noqa: BLE001
            pass
        _pool = None
        _pool_workers = 0


def iter_chunks(buf: bytearray, frame_bytes: int, chunk_frames: int) -> list[np.ndarray]:
    """バッファから 1 秒ぶんの (frames, channels) float64 配列を取り出せるだけ取り出す.

    buf は消費した分だけ先頭から削られる。**フレーム境界を跨いだ切り出しは行わない**
    （パイプからの読み出しは 4 バイト境界で終わる保証が無く、素朴に reshape すると
    「buffer size must be a multiple of element size」で落ちる）。
    """
    out: list[np.ndarray] = []
    chunk_bytes = frame_bytes * chunk_frames
    while len(buf) >= chunk_bytes:
        raw = bytes(buf[:chunk_bytes])
        del buf[:chunk_bytes]
        arr = np.frombuffer(raw, dtype="<i2").astype(np.float64) / _INT16_FULL_SCALE
        out.append(arr.reshape(-1, frame_bytes // _BYTES_PER_SAMPLE))
    return out


def _split_lr(block: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """L/R を連続配列として分離する.

    portal は sf.blocks(always_2d=True) の列を .copy() して渡している。
    librosa は連続配列を前提にするため、ここでも必ず copy する（ビューを渡さない）。
    モノラル入力時は両チャネルを同一にする（portal のフォールバックと同じ）。
    """
    if block.shape[1] >= 2:
        return block[:, 0].copy(), block[:, 1].copy()
    mono = block[:, 0].copy()
    return mono, mono.copy()


async def analyze_pcm_stream(
    pcm: AsyncIterator[bytes],
    *,
    sample_rate: int,
    channels: int,
    chunk_duration_sec: float,
    max_inflight: int | None = None,
) -> list[dict]:
    """PCM ストリームを解析し、チャンク特徴量のリストを時系列順で返す.

    戻り値は portal の stream_and_analyze と同一形式（1秒ごとの dict のリスト）で、
    そのまま compress_to_macro_windows / compute_acoustic_scores / summarize_sound_profile
    に渡せる。

    Raises
    ------
    AnalyzeError: 解析可能なチャンクが 1 つも得られなかった場合。
    """
    pool = get_pool()
    if max_inflight is None:
        # 在庫が積み上がらない程度に。1チャンク約 768KB(48k stereo float64) なので
        # 4 * workers で概ね数十 MB に収まる。
        max_inflight = max(4, _pool_workers * 4)

    frame_bytes = channels * _BYTES_PER_SAMPLE
    chunk_frames = int(sample_rate * chunk_duration_sec)
    if chunk_frames <= 0:
        raise AnalyzeError(f"チャンク長が不正です: {chunk_duration_sec}")

    loop = asyncio.get_running_loop()
    buf = bytearray()
    results: list[dict | None] = []
    pending: list[tuple[int, asyncio.Future]] = []
    failures = 0

    async def collect(limit: int) -> None:
        """in-flight が limit を下回るまで結果を回収する."""
        nonlocal failures
        while len(pending) > limit:
            idx, fut = pending.pop(0)
            try:
                results[idx] = await fut
            except Exception as e:  # noqa: BLE001 — 1チャンクの失敗で全体を落とさない
                failures += 1
                if failures <= 5:
                    logger.warning("チャンク %d の解析に失敗: %s: %s", idx, type(e).__name__, e)
                results[idx] = dict(_SAFE_CHUNK)

    def submit(block: np.ndarray) -> None:
        y_l, y_r = _split_lr(block)
        idx = len(results)
        results.append(None)
        fut = loop.run_in_executor(pool, _worker, y_l, y_r, sample_rate)
        pending.append((idx, fut))

    try:
        async for piece in pcm:
            buf.extend(piece)
            for block in iter_chunks(buf, frame_bytes, chunk_frames):
                submit(block)
            await collect(max_inflight)

        # 端数（1秒未満の末尾）。portal は sf.blocks が返す短いブロックも解析するため揃える。
        usable = (len(buf) // frame_bytes) * frame_bytes
        if usable > 0:
            raw = bytes(buf[:usable])
            arr = np.frombuffer(raw, dtype="<i2").astype(np.float64) / _INT16_FULL_SCALE
            submit(arr.reshape(-1, channels))
        del buf[:]

        await collect(0)

    except Exception:
        for _, fut in pending:
            fut.cancel()
        raise

    if failures:
        logger.warning("解析失敗チャンク: %d / %d（安全値で補填）", failures, len(results))

    final = [r if r is not None else dict(_SAFE_CHUNK) for r in results]
    if not final:
        raise AnalyzeError("解析対象のチャンクが 0 件でした（音声が空の可能性）")
    if failures == len(final):
        raise AnalyzeError(f"全 {len(final)} チャンクの解析に失敗しました")

    logger.info("音響解析完了: %d チャンク（失敗 %d）", len(final), failures)
    return final
