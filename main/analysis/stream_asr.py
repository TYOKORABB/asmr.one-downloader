"""whisper.cpp を stdin 経由で駆動する ASR 層.

portal の local_ai._run_whisper と同じ CLI・同じ JSON パース・同じオフセット補正を行い、
入力ファイルのパスだけを stdin に置き換えたもの。出力形式は portal の transcribe_wav と
互換（{"engine","model","language","sampled","text","segments":[{start,end,text}]}）で、
そのまま build_and_upload_transcript に渡せる。

whisper-cli は stdin を読み切ってから処理を開始するため、ここは真のストリーミングでは
なくメモリ上の WAV を流し込む形になる（1 時間音源で約 115MB）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import tempfile
from pathlib import Path

from main.analysis.errors import ToolNotFoundError, TranscribeError

logger = logging.getLogger(__name__)

_WAV_HEADER_BYTES = 44
_ASR_SR = 16_000
_ASR_BYTES_PER_SEC = _ASR_SR * 2  # mono / 16bit


def resolve_whisper_bin() -> str:
    """whisper-cli の絶対パスを解決する（PATH に依存しない）."""
    env = os.getenv("WHISPER_CPP_BIN")
    if env:
        p = Path(env)
        if p.is_file() and os.access(p, os.X_OK):
            return str(p)
        found = shutil.which(env)
        if found:
            return found
    for name in ("whisper-cli", "main"):
        found = shutil.which(name)
        if found:
            return found
    fallback = Path.home() / ".local" / "bin" / "whisper-cli"
    if fallback.is_file() and os.access(fallback, os.X_OK):
        return str(fallback)
    raise ToolNotFoundError(
        "whisper-cli が見つかりません。WHISPER_CPP_BIN を設定してください。"
    )


def resolve_model() -> str:
    """ggml モデルのパスを返す。未設定なら ASR をスキップさせる."""
    model = os.getenv("WHISPER_CPP_MODEL")
    if not model:
        raise TranscribeError(
            "WHISPER_CPP_MODEL が未設定です（ASR をスキップします）"
        )
    if not Path(model).is_file():
        raise TranscribeError(f"whisper モデルが見つかりません: {model}")
    return model


def wav_duration_sec(wav: bytes) -> float:
    """16k/mono/16bit WAV のおおよその尺（ヘッダ長を差し引いた実データ量から）."""
    if len(wav) <= _WAV_HEADER_BYTES:
        return 0.0
    return (len(wav) - _WAV_HEADER_BYTES) / _ASR_BYTES_PER_SEC


def _plan_segments(duration_sec: float) -> list[tuple[float, float]]:
    """ASR 対象区間を決める（portal の local_ai._plan_segments と同一の考え方）.

    ASR_MAX_MINUTES_PER_TRACK <= 0 なら全体を 1 区間。超過時は冒頭を含む等間隔サンプリング。
    """
    try:
        max_min = float(os.getenv("ASR_MAX_MINUTES_PER_TRACK", "0"))
    except ValueError:
        max_min = 0.0
    try:
        n_seg = int(os.getenv("ASR_SAMPLE_SEGMENTS", "4"))
    except ValueError:
        n_seg = 4

    budget = max_min * 60.0
    if budget <= 0 or duration_sec <= budget:
        return [(0.0, duration_sec)]

    n = min(n_seg, max(1, int(budget // 30) or 1))
    seg_dur = budget / n
    if n == 1:
        return [(0.0, seg_dur)]
    last_start = max(0.0, duration_sec - seg_dur)
    return [
        (round(min(last_start, (last_start * i) / (n - 1)), 2), round(seg_dur, 2))
        for i in range(n)
    ]


def _parse_segments(data: dict, offset_sec: float) -> list[dict]:
    """whisper.cpp の JSON をセグメント列へ変換する.

    offsets は **ファイル先頭基準の絶対 ms**。`-ot` はデコード開始位置
    (seek_start = offset_ms/10) をずらすだけで、セグメント時刻は seek から
    計算される（whisper.cpp src: `t0 = seek + 2*(...)`）ため既にオフセットを含む。
    ここで offset_sec を足すと二重計上になるので足さない。
    引数は呼び出し側の互換維持のため残している。
    """
    _ = offset_sec
    out: list[dict] = []
    for item in data.get("transcription", []) or []:
        text = (item.get("text") or "").strip()
        if not text:
            continue
        offsets = item.get("offsets") or {}
        start_ms = float(offsets.get("from", 0))
        end_ms = float(offsets.get("to", 0))
        out.append({
            "start": round(start_ms / 1000.0, 2),
            "end": round(end_ms / 1000.0, 2),
            "text": text,
        })
    return out


async def _run_once(
    bin_path: str,
    model: str,
    wav: bytes,
    offset_sec: float,
    dur_sec: float,
    timeout_sec: float,
) -> list[dict]:
    """1 区間ぶん whisper.cpp を実行する."""
    language = os.getenv("WHISPER_LANGUAGE", "ja")
    threads = os.getenv("WHISPER_THREADS") or str(os.cpu_count() or 4)
    use_gpu = os.getenv("WHISPER_USE_GPU", "1") != "0"

    # JSON は小さい（1トラックで数十〜数百KB）ため一時ファイルで受ける。
    # 音源本体はディスクに書かないという方針は維持される。
    with tempfile.TemporaryDirectory(prefix="asmr_asr_") as td:
        prefix = Path(td) / "out"
        cmd = [
            bin_path,
            "-m", model,
            "-f", "-",                 # stdin から読む
            "-l", language,
            "-t", threads,
            "-oj",
            "-of", str(prefix),
            "-ot", str(int(offset_sec * 1000)),
        ]
        if dur_sec and dur_sec > 0:
            cmd += ["-d", str(int(dur_sec * 1000))]
        if not use_gpu:
            cmd += ["--no-gpu"]

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as e:
            raise ToolNotFoundError(f"whisper-cli を起動できません: {bin_path}") from e

        try:
            _, stderr = await asyncio.wait_for(proc.communicate(input=wav), timeout=timeout_sec)
        except asyncio.TimeoutError as e:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            await asyncio.gather(proc.wait(), return_exceptions=True)
            raise TranscribeError(f"whisper がタイムアウトしました（{timeout_sec:.0f}秒）") from e

        if proc.returncode != 0:
            msg = (stderr or b"").decode("utf-8", errors="replace").strip()
            raise TranscribeError(
                f"whisper が異常終了しました (code={proc.returncode}): {msg[-400:]}"
            )

        json_path = Path(str(prefix) + ".json")
        if not json_path.is_file():
            raise TranscribeError("whisper の JSON 出力が生成されませんでした")
        try:
            # -oj の出力には稀に不正な UTF-8 バイトが混じる（実測 0xa8 invalid start byte）。
            # strict デコードだとそのトラックの文字起こしが丸ごと失われるため、
            # 壊れた1文字だけ置換して本文を救う（portal 側 local_ai と同じ方針）。
            data = json.loads(json_path.read_text(encoding="utf-8", errors="replace"))
        except Exception as e:  # noqa: BLE001
            raise TranscribeError(f"whisper の JSON をパースできません: {e}") from e

    return _parse_segments(data, offset_sec)


async def transcribe_wav_bytes(
    wav: bytes,
    *,
    timeout_sec: float | None = None,
) -> dict | None:
    """メモリ上の 16k/mono WAV を文字起こしする.

    Returns
    -------
    dict | None
        portal の transcribe_wav と同形式。ASR 未設定・結果が空なら None
        （呼び出し側は「文字起こし無し」として安全に続行できる）。
    """
    if not wav or len(wav) <= _WAV_HEADER_BYTES:
        logger.warning("ASR 入力が空のため文字起こしをスキップします")
        return None

    try:
        model = resolve_model()
        bin_path = resolve_whisper_bin()
    except (TranscribeError, ToolNotFoundError) as e:
        logger.info("ASR をスキップ: %s", e)
        return None

    duration = wav_duration_sec(wav)
    plan = _plan_segments(duration)
    sampled = len(plan) > 1 or (plan and plan[0][1] < duration - 1.0)

    if timeout_sec is None:
        # GPU で実時間の約 20 倍速。3 倍のマージンを取り、最低 10 分は待つ。
        timeout_sec = max(600.0, duration / 20.0 * 3.0)

    segments: list[dict] = []
    for offset, dur in plan:
        try:
            segments.extend(await _run_once(bin_path, model, wav, offset, dur, timeout_sec))
        except TranscribeError as e:
            # 一部区間の失敗で全体を捨てない（部分的な文字起こしでもレビューには使える）
            logger.warning("ASR 区間 [%.1fs] に失敗（続行）: %s", offset, e)

    if not segments:
        logger.warning("文字起こし結果が空でした")
        return None

    segments.sort(key=lambda s: s["start"])
    text = "\n".join(s["text"] for s in segments).strip()
    if not text:
        return None

    return {
        "engine": "whisper.cpp",
        "model": Path(model).name,
        "language": os.getenv("WHISPER_LANGUAGE", "ja"),
        "sampled": bool(sampled),
        "text": text,
        "segments": segments,
    }
