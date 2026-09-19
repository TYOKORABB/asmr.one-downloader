"""作品(RJ)単位のストリーミング解析パイプライン.

音源をディスクに置かずに、asmr-portal の Phase 1 / Phase 1.5 と同等の成果物を作る:

    asmr.one CDN ──▶ ffmpeg(パイプ) ─┬─▶ 48k/stereo → 音響解析 → chunk_results
                                      └─▶ 16k/mono   → whisper.cpp(stdin) → segments
                                              │
                                              ▼
                     per-track JSON ─▶ R2 ─▶ asmr_tracks upsert
                     total_heatmap  ─▶ R2
                     transcript     ─▶ R2 ─▶ transcript_url 保存 + review_jobs 投入

算出ロジックは全て portal から import した同一コードを呼ぶ。ここが持つのは配管だけ。
ディスクに書くのは数十〜数百 KB の JSON のみ（アップロード後に破棄）。
"""
from __future__ import annotations

import asyncio
import json
import logging
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Sequence

from main.analysis import format_select, portal_bridge
from main.analysis.dual_stream import DualStream
from main.analysis.errors import (
    AnalysisError,
    AnalyzeError,
    DecodeError,
    SkipWork,
    TranscribeError,
    UploadError,
)
from main.analysis.stream_analyze import analyze_pcm_stream, warmup_pool
from main.analysis.stream_asr import transcribe_wav_bytes

logger = logging.getLogger(__name__)


class TrackOutcome:
    """1 トラックの処理結果."""

    def __init__(self, title: str) -> None:
        self.title = title
        self.ok = False
        self.error: str | None = None
        self.duration_sec = 0.0
        self.chunk_results: list[dict] = []
        self.compressed: dict | None = None
        self.scores: dict | None = None
        self.sound_profile: dict | None = None
        self.asr: dict | None = None
        self.json_path: Path | None = None
        self.lossy = False


async def analyze_track(
    stream_factory,
    *,
    title: str,
    params: dict[str, Any],
    on_input_bytes=None,
) -> TrackOutcome:
    """1 トラックを取得しながら解析する（ディスク書き込み無し）.

    Parameters
    ----------
    stream_factory:
        呼ぶと「圧縮音声のバイト列を返す非同期イテレータ」を返す callable。
        再試行のたびに新しいストリームを開けるよう callable にしている。
    """
    core = portal_bridge.core()
    local_ai = portal_bridge.local_ai()

    out = TrackOutcome(title)
    out.lossy = not format_select.is_lossless(title)

    ds = DualStream(
        stream_factory(),
        sample_rate=params["sample_rate"],
        channels=params["channels"],
        on_input_bytes=on_input_bytes,
    )

    chunk_results = await analyze_pcm_stream(
        ds.pcm(),
        sample_rate=params["sample_rate"],
        channels=params["channels"],
        chunk_duration_sec=params["chunk_duration_sec"],
    )

    bytes_per_sec = params["sample_rate"] * params["channels"] * 2
    out.duration_sec = round(ds.pcm_bytes / bytes_per_sec, 2)
    out.chunk_results = chunk_results

    # --- 算出はすべて portal のコード（このリポジトリでは再定義しない） ---
    out.compressed = core.compress_to_macro_windows(
        chunk_results, window_sec=params["chunk_duration_sec"], macro_sec=15.0
    )
    try:
        out.sound_profile = local_ai.summarize_sound_profile(chunk_results)
    except Exception as e:  # noqa: BLE001 — プロファイルは付加情報なので落とさない
        logger.warning("音プロファイルの生成に失敗（続行）: %s", e)
        out.sound_profile = {"stats": {}, "tags": [], "summary": ""}

    # --- ASR（失敗しても解析結果は残す） ---
    if ds.asr_wav:
        try:
            out.asr = await transcribe_wav_bytes(ds.asr_wav)
            if ds.asr_truncated:
                logger.warning("ASR 入力が上限で切り捨てられました: %s", title)
        except TranscribeError as e:
            logger.warning("文字起こしに失敗（続行）: %s: %s", title, e)
        except Exception as e:  # noqa: BLE001
            logger.warning("文字起こしで予期しない失敗（続行）: %s: %s", title, e)
    else:
        logger.warning("ASR 用ストリームが空でした: %s", title)

    out.ok = True
    return out


def _persist_track(
    outcome: TrackOutcome,
    *,
    rj_code: str,
    output_dir: Path,
    dlsite_metadata: dict | None,
    price_jpy: int | None,
) -> None:
    """per-track JSON を保存し、R2 と Supabase へ反映する.

    Raises
    ------
    UploadError: R2 アップロードに失敗（DB の URL が壊れるため続行しない）。
    """
    batch = portal_bridge.batch()

    outcome.scores = batch.compute_acoustic_scores(
        outcome.chunk_results, outcome.duration_sec, price_jpy
    )

    db_metadata = dict(dlsite_metadata or {})
    db_metadata.setdefault("rj_code", rj_code)

    # 音源の可逆/非可逆は R2 の JSON 側にだけ残す。
    # upload_metadata_to_supabase は metadata を record にそのまま merge するため、
    # asmr_tracks に存在しないキーを混ぜると PostgREST が 400 を返して行が書けない
    # （"Could not find the 'source_format' column ... in the schema cache"）。
    json_metadata = dict(db_metadata)
    json_metadata["source_format"] = "lossy" if outcome.lossy else "lossless"

    json_path = batch.save_result_json(
        outcome.compressed, outcome.title, output_dir, metadata=json_metadata
    )
    outcome.json_path = json_path

    url = batch.upload_json_to_r2(json_path, rj_code)
    if not url:
        raise UploadError(f"R2 アップロードに失敗: {outcome.title}")

    # filepath は R2 のオブジェクトキー組み立てで RJ を拾わせるためだけに使われる
    # （実ファイルは開かれない）。portal の extract_rj_code_from_path と整合させる。
    synthetic_path = str(Path(rj_code) / outcome.title)
    row_id = batch.upload_metadata_to_supabase(
        source_file=outcome.title,
        duration_sec=outcome.duration_sec,
        json_path=str(json_path),
        filepath=synthetic_path,
        metadata=db_metadata,
        scores=outcome.scores,
    )
    # portal 側は例外を握り潰して空文字を返す仕様なので、戻り値で成否を判定する。
    # ここを見ないと「解析は成功したのに DB に行が無い」状態を見逃す。
    if not row_id:
        raise UploadError(
            f"Supabase upsert に失敗しました: {outcome.title}"
            "（portal 側のログに API エラーの詳細が出ています）"
        )


def _build_transcript_payload(
    outcomes: Sequence[TrackOutcome],
    *,
    rj_code: str,
    work_title: str | None,
) -> dict | None:
    """portal の build_and_upload_transcript と同じ形の payload を組む.

    portal 側の関数は内部で transcribe_wav(Path) を呼ぶためそのまま使えない。
    ここで組むのは payload の器だけで、集約は portal の _aggregate_sound_profiles を使う。
    """
    batch = portal_bridge.batch()

    tracks_payload: list[dict] = []
    profiles: list[dict] = []
    for o in outcomes:
        profile = o.sound_profile or {"stats": {}, "tags": [], "summary": ""}
        profiles.append(profile)
        tracks_payload.append({
            "file": o.title,
            "duration_sec": o.duration_sec,
            "sound_profile": profile,
            "asr": o.asr,
        })

    if not any(t.get("asr") and t["asr"].get("text") for t in tracks_payload):
        return None

    return {
        "version": "1.0",
        "rj_code": rj_code,
        "work_title": work_title,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "sound_profile": batch._aggregate_sound_profiles(profiles),
        "tracks": tracks_payload,
    }


def _persist_transcript(payload: dict, *, rj_code: str, output_dir: Path) -> str | None:
    batch = portal_bridge.batch()
    out_path = output_dir / f"{rj_code}_transcript.json"
    try:
        out_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, default=batch._json_default),
            encoding="utf-8",
        )
    except Exception as e:  # noqa: BLE001
        logger.error("transcript の保存に失敗: %s", e)
        return None

    url = batch.upload_json_to_r2(out_path, rj_code)
    if not url:
        logger.warning("transcript の R2 アップロードに失敗: %s", rj_code)
        return None

    try:
        batch._save_transcript_url_and_seed_review(rj_code, url)
    except Exception as e:  # noqa: BLE001
        logger.warning("transcript_url の保存 / review_jobs 投入に失敗: %s", e)
    return url


async def process_work(
    rj_code: str,
    tracks: Sequence[Any],
    stream_factory_for,
    *,
    work_title: str | None = None,
    fetch_dlsite: bool = True,
    on_input_bytes=None,
) -> dict[str, Any]:
    """作品 1 本を処理する.

    Parameters
    ----------
    tracks:
        TrackItem 相当のリスト（`title` / `type` を持つ）。フォーマット選択はここで行う。
    stream_factory_for:
        `track -> (() -> AsyncIterator[bytes])` を返す callable。

    Returns
    -------
    dict: 処理結果のサマリ。

    Raises
    ------
    SkipWork: 対応フォーマットの音源が 1 本も無い。
    AnalysisError: 全トラックが失敗した。
    """
    params = portal_bridge.analysis_params()

    # ワーカーはパイプもスレッドも作る前に起動しておく（fd 継承とスレッド中 fork を避ける）
    warmup_pool()

    selected, fmt_report = format_select.select_tracks(tracks)

    if not selected:
        raise SkipWork(
            "対応フォーマットの音源がありません"
            f"（除外: {', '.join(sorted(set(fmt_report['skipped_unsupported']))[:5]) or 'なし'}）",
            rj_code=rj_code,
        )

    logger.info(
        "作品 %s: %d トラックを処理（可逆 %d / 非可逆 %d）",
        rj_code, len(selected), fmt_report["lossless"], fmt_report["lossy"],
    )

    # DLsite メタデータ（既存のスクレイパを流用。アクセス間隔制御は portal 側に内蔵）
    dlsite_metadata: dict | None = None
    if fetch_dlsite:
        try:
            batch = portal_bridge.batch()
            dlsite_metadata = await asyncio.to_thread(batch.fetch_dlsite_metadata, rj_code)
            if dlsite_metadata is None:
                logger.warning("DLsite メタデータを取得できませんでした: %s", rj_code)
        except Exception as e:  # noqa: BLE001 — メタデータ無しでも解析は続行する
            logger.warning("DLsite スクレイプに失敗（続行）: %s: %s", rj_code, e)

    price_jpy = None
    if dlsite_metadata:
        try:
            price_jpy = int(dlsite_metadata.get("price_jpy") or 0) or None
        except (TypeError, ValueError):
            price_jpy = None
        work_title = work_title or dlsite_metadata.get("work_title")

    outcomes: list[TrackOutcome] = []
    failures: list[tuple[str, str]] = []

    with tempfile.TemporaryDirectory(prefix=f"asmr_out_{rj_code}_") as td:
        output_dir = Path(td)

        for track in selected:
            title = getattr(track, "title", "unknown")
            try:
                outcome = await analyze_track(
                    stream_factory_for(track),
                    title=title,
                    params=params,
                    on_input_bytes=on_input_bytes,
                )
            except (DecodeError, AnalyzeError) as e:
                logger.error("トラック解析に失敗: %s: %s", title, e)
                failures.append((title, f"{type(e).__name__}: {e}"))
                continue
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001 — 1本の想定外で作品全体を落とさない
                logger.exception("トラック処理で予期しない失敗: %s", title)
                failures.append((title, f"{type(e).__name__}: {e}"))
                continue

            try:
                await asyncio.to_thread(
                    _persist_track,
                    outcome,
                    rj_code=rj_code,
                    output_dir=output_dir,
                    dlsite_metadata=dlsite_metadata,
                    price_jpy=price_jpy,
                )
            except UploadError as e:
                logger.error("永続化に失敗: %s: %s", title, e)
                failures.append((title, str(e)))
                continue
            except Exception as e:  # noqa: BLE001
                logger.exception("永続化で予期しない失敗: %s", title)
                failures.append((title, f"{type(e).__name__}: {e}"))
                continue

            outcomes.append(outcome)
            logger.info(
                "  ✓ %s（%.0f秒 / %d チャンク / ASR %s）",
                title, outcome.duration_sec, len(outcome.chunk_results),
                "有" if outcome.asr else "無",
            )

        if not outcomes:
            raise AnalysisError(
                f"作品 {rj_code}: 全 {len(selected)} トラックの処理に失敗しました"
                + (f"（例: {failures[0][1][:200]}）" if failures else "")
            )

        # 作品単位のスコア: トラックごとに書いた刺激度・没入度を、全トラックの
        # 15秒マクロから出し直した作品の値で上書きする（portal の update_work_scores）。
        # これをしないとサイトは「代表1行＝たまたま選ばれた1トラック」の値を出す。
        try:
            batch = portal_bridge.batch()
            await asyncio.to_thread(
                batch.update_work_scores, [o.compressed for o in outcomes if o.compressed], rj_code
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("作品単位スコアの更新に失敗（続行）: %s", e)

        # 総合ヒートマップ: portal の実装は audio_file.stem で JSON を探すだけで
        # 音源本体を開かないため、合成 Path を渡せばそのまま使える。
        heatmap_url = None
        try:
            batch = portal_bridge.batch()
            synthetic = [Path(o.title) for o in outcomes]
            total_path = await asyncio.to_thread(
                batch.generate_total_heatmap, synthetic, output_dir, rj_code
            )
            if total_path:
                heatmap_url = await asyncio.to_thread(
                    batch.upload_json_to_r2, total_path, rj_code
                )
        except Exception as e:  # noqa: BLE001
            logger.warning("総合ヒートマップの生成に失敗（続行）: %s", e)

        # transcript（Phase 1.5 相当）
        transcript_url = None
        payload = _build_transcript_payload(outcomes, rj_code=rj_code, work_title=work_title)
        if payload is None:
            logger.info("文字起こしが全トラックで空のため transcript を保存しません: %s", rj_code)
        else:
            transcript_url = await asyncio.to_thread(
                _persist_transcript, payload, rj_code=rj_code, output_dir=output_dir
            )

        # 実時間タイムラインと音の要約（作品ページの層A/B・レポートの時系列の素材）。
        # heatmap と transcript を R2 に上げ終えた後に作る。失敗しても続行。
        try:
            await asyncio.to_thread(portal_bridge.batch().refresh_work_timeline, rj_code)
        except Exception as e:  # noqa: BLE001
            logger.warning("実時間タイムラインの作成に失敗（続行）: %s", e)

    return {
        "rj_code": rj_code,
        "tracks_total": len(selected),
        "tracks_ok": len(outcomes),
        "tracks_failed": len(failures),
        "failures": failures,
        "duration_sec": round(sum(o.duration_sec for o in outcomes), 2),
        "source_format": format_select.source_format_label(o.title for o in outcomes),
        "heatmap_url": heatmap_url,
        "transcript_url": transcript_url,
    }
