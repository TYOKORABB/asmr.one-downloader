"""実行前チェック.

新規システム(このダウンローダ)と既存システム(asmr-portal)の結合部は、
「設定漏れに気づかないまま走り出して途中で落ちる」のが最も高くつく。
ネットワークで音源を取得したあとに永続化で失敗すると、再取得＝再ダウンロードになるため。
そこで **1バイトもダウンロードする前に** 環境を検証する。

各項目は fatal / warn に分類する:
  fatal … 欠けると処理が完遂しない（portal / ffmpeg / R2 / Supabase）
  warn  … 欠けても縮退運転できる（whisper が無ければ ASR 無しで解析だけ行う）
"""
from __future__ import annotations

import logging
import os
import shutil
from dataclasses import dataclass, field

from main.analysis.errors import PreflightError

logger = logging.getLogger(__name__)


@dataclass
class CheckResult:
    name: str
    ok: bool
    detail: str = ""
    fatal: bool = True


@dataclass
class PreflightReport:
    results: list[CheckResult] = field(default_factory=list)

    @property
    def failures(self) -> list[CheckResult]:
        return [r for r in self.results if not r.ok and r.fatal]

    @property
    def warnings(self) -> list[CheckResult]:
        return [r for r in self.results if not r.ok and not r.fatal]

    @property
    def ok(self) -> bool:
        return not self.failures

    def raise_if_failed(self) -> None:
        if self.ok:
            return
        lines = [f"  ✗ {r.name}: {r.detail}" for r in self.failures]
        raise PreflightError(
            "実行前チェックに失敗しました。ダウンロードを開始せず中止します:\n"
            + "\n".join(lines)
        )

    def log(self) -> None:
        for r in self.results:
            if r.ok:
                logger.info("  ✓ %s %s", r.name, f"({r.detail})" if r.detail else "")
            elif r.fatal:
                logger.error("  ✗ %s: %s", r.name, r.detail)
            else:
                logger.warning("  ! %s: %s（縮退運転）", r.name, r.detail)


def _check_portal() -> list[CheckResult]:
    out: list[CheckResult] = []
    try:
        from main.analysis import portal_bridge

        portal_dir = portal_bridge.resolve_portal_dir()
        out.append(CheckResult("asmr-portal", True, str(portal_dir)))
    except Exception as e:  # noqa: BLE001
        return [CheckResult("asmr-portal", False, str(e))]

    try:
        portal_bridge.load_portal_env()
        portal_bridge.core()
        params = portal_bridge.analysis_params()
        out.append(CheckResult(
            "音響コア", True,
            f"{params['sample_rate']}Hz/{params['channels']}ch/"
            f"{params['chunk_duration_sec']}s",
        ))
    except Exception as e:  # noqa: BLE001
        out.append(CheckResult("音響コア", False, str(e)))
        return out

    try:
        portal_bridge.batch()
        out.append(CheckResult("portal 配管", True, "asmr_batch_pipeline"))
    except Exception as e:  # noqa: BLE001
        out.append(CheckResult("portal 配管", False, str(e)))
    return out


def _check_ffmpeg() -> CheckResult:
    try:
        from main.analysis.ffmpeg_stream import resolve_ffmpeg

        return CheckResult("ffmpeg", True, resolve_ffmpeg())
    except Exception as e:  # noqa: BLE001
        return CheckResult("ffmpeg", False, str(e))


def _check_whisper() -> list[CheckResult]:
    """ASR は無くても解析は成立するため warn 扱い."""
    out: list[CheckResult] = []
    model = os.getenv("WHISPER_CPP_MODEL")
    if not model:
        out.append(CheckResult(
            "whisper モデル", False,
            "WHISPER_CPP_MODEL 未設定（文字起こし無しで続行）", fatal=False,
        ))
        return out
    if not os.path.isfile(model):
        out.append(CheckResult(
            "whisper モデル", False, f"見つかりません: {model}", fatal=False,
        ))
        return out
    out.append(CheckResult("whisper モデル", True, os.path.basename(model)))

    try:
        from main.analysis.stream_asr import resolve_whisper_bin

        out.append(CheckResult("whisper-cli", True, resolve_whisper_bin()))
    except Exception as e:  # noqa: BLE001
        out.append(CheckResult("whisper-cli", False, str(e), fatal=False))
    return out


def _classify_supabase_key(key: str) -> tuple[bool | None, str]:
    """Supabase キーが書き込み可能なサーバー側キーか判定する.

    Supabase には 2 系統の鍵形式があるため両方を見る:
      - 新形式: sb_secret_… (サーバー側・書込可) / sb_publishable_… (公開・書込不可)
      - 旧形式: JWT で role クレームが service_role / anon

    Returns
    -------
    (True|False|None, 説明)
        None は「判定できない」= 停止せず警告に留める。
    """
    if key.startswith("sb_secret_"):
        return True, "secret key（サーバー側）"
    if key.startswith("sb_publishable_"):
        return False, "publishable key が指定されています"

    if key.count(".") == 2:
        try:
            import base64
            import json as _json

            payload = key.split(".")[1]
            payload += "=" * (-len(payload) % 4)
            role = _json.loads(base64.urlsafe_b64decode(payload)).get("role", "")
        except Exception:  # noqa: BLE001
            return None, "JWT を解析できませんでした（role 不明）"
        if role == "service_role":
            return True, "role=service_role"
        if role:
            return False, f"role={role}"
        return None, "JWT に role クレームがありません"

    return None, "未知のキー形式（書き込み可否を判定できません）"


def _check_persistence() -> list[CheckResult]:
    out: list[CheckResult] = []

    sb_url = os.getenv("SUPABASE_URL")
    sb_key = os.getenv("SUPABASE_KEY")
    if not (sb_url and sb_key):
        out.append(CheckResult(
            "Supabase", False, "SUPABASE_URL / SUPABASE_KEY が未設定",
        ))
        return out

    ok, hint = _classify_supabase_key(sb_key)
    if ok is True:
        out.append(CheckResult("Supabase", True, hint))
    elif ok is False:
        out.append(CheckResult(
            "Supabase キー", False,
            f"{hint}。書き込みが RLS で拒否されます（サーバー側キーが必要）",
        ))
        return out
    else:
        # 形式を判定できない場合は止めない。ただし黙って通さず warn に落とす。
        out.append(CheckResult("Supabase", False, hint, fatal=False))

    missing = [k for k in ("R2_ENDPOINT", "R2_ACCESS_KEY", "R2_SECRET_KEY", "R2_BUCKET_NAME")
               if not os.getenv(k)]
    if missing:
        out.append(CheckResult("Cloudflare R2", False, f"未設定: {', '.join(missing)}"))
    else:
        out.append(CheckResult("Cloudflare R2", True, os.getenv("R2_BUCKET_NAME", "")))
    return out


def _check_resources() -> list[CheckResult]:
    out: list[CheckResult] = []
    cpu = os.cpu_count() or 1
    out.append(CheckResult("CPU", True, f"{cpu} コア"))

    # 出力 JSON 用の空き（音源は書かないので少量で足りる）
    try:
        free_gb = shutil.disk_usage(".").free / 1024**3
        ok = free_gb >= 1.0
        out.append(CheckResult(
            "ディスク空き", ok, f"{free_gb:.1f} GB",
            fatal=False,
        ))
    except Exception as e:  # noqa: BLE001
        out.append(CheckResult("ディスク空き", False, str(e), fatal=False))
    return out


def run_preflight(*, require_persistence: bool = True) -> PreflightReport:
    """全チェックを実行してレポートを返す（例外は投げない）.

    Parameters
    ----------
    require_persistence:
        False にすると R2 / Supabase の欠落を warn に落とす（ドライラン用）。
    """
    report = PreflightReport()
    report.results.extend(_check_portal())
    report.results.append(_check_ffmpeg())
    report.results.extend(_check_whisper())

    persistence = _check_persistence()
    if not require_persistence:
        for r in persistence:
            r.fatal = False
    report.results.extend(persistence)

    report.results.extend(_check_resources())
    return report
