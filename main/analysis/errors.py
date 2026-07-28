"""解析パイプラインの例外型.

新規システム(このダウンローダ)と既存システム(asmr-portal)の結合部では
「どちら側の、どの段階で落ちたか」が切り分けの大半を占めるため、
失敗を発生源ごとに型で区別する。呼び出し側は型で再試行可否を判断する。
"""
from __future__ import annotations


class AnalysisError(Exception):
    """解析パイプラインの基底例外."""


# --- 起動前の環境不備（再試行しても直らない。人間の介入が要る） ---

class PreflightError(AnalysisError):
    """実行前チェックの失敗（依存の欠落・設定不備）."""


class PortalUnavailableError(PreflightError):
    """asmr-portal のモジュールを解決/import できない."""


class ToolNotFoundError(PreflightError):
    """外部バイナリ(ffmpeg / whisper-cli)が見つからない."""


# --- 実行時の失敗（再試行の余地がある） ---

class TransientError(AnalysisError):
    """再試行で回復しうる失敗の基底."""


class DecodeError(TransientError):
    """ffmpeg のデコード/正規化に失敗."""


class AnalyzeError(TransientError):
    """音響解析(チャンク処理)に失敗."""


class TranscribeError(TransientError):
    """ASR に失敗."""


class UploadError(TransientError):
    """R2 / Supabase への永続化に失敗."""


# --- 方針による意図的なスキップ（失敗ではない） ---

class SkipWork(AnalysisError):
    """方針上この作品を処理しない（例: 対応フォーマットが無い）.

    呼び出し側はこれをエラーとして数えず、理由をログに残して次へ進む。
    """

    def __init__(self, reason: str, *, rj_code: str | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.rj_code = rj_code
