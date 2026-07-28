"""asmr-portal 連携のストリーミング解析パイプライン.

音源をディスクに保存せず、asmr.one から取得したストリームを直接
asmr-portal の音響コアへ流し込んで解析結果のみを残す。

前提:
  - **asmr-portal の .venv で実行すること**（librosa / mosqito / supabase 等）。
  - asmr-portal のコードは import するだけで一切変更しない。

主な入口:
  run_preflight()  … 1バイトもダウンロードする前の環境検証
  process_work()   … 作品 1 本の取得〜解析〜永続化
"""
from __future__ import annotations

from main.analysis.errors import (
    AnalysisError,
    AnalyzeError,
    DecodeError,
    PortalUnavailableError,
    PreflightError,
    SkipWork,
    ToolNotFoundError,
    TranscribeError,
    TransientError,
    UploadError,
)
from main.analysis.portal_bridge import acquire_heavy_lock
from main.analysis.preflight import PreflightReport, run_preflight
from main.analysis.stream_analyze import shutdown_pool
from main.analysis.work_pipeline import process_work

__all__ = [
    "acquire_heavy_lock",
    "AnalysisError",
    "AnalyzeError",
    "DecodeError",
    "PortalUnavailableError",
    "PreflightError",
    "PreflightReport",
    "SkipWork",
    "ToolNotFoundError",
    "TranscribeError",
    "TransientError",
    "UploadError",
    "process_work",
    "run_preflight",
    "shutdown_pool",
]
