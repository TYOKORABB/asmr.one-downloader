"""asmr-portal のモジュールを解決して import する層.

方針:
  - portal 側のコードは **一切変更しない**。ここは import するだけの片方向依存。
  - 音響コアロジック(asmr_core_logic)は同一のコードオブジェクトを共有するため、
    アルゴリズム・パラメータ・ライブラリの複製は発生しない(不可侵規約を満たす)。
  - 解決に失敗したら PortalUnavailableError で即座に落とす。
    「import できたつもりで None を掴む」状態を作らない。

実行環境:
  librosa / mosqito / playwright / supabase / boto3 を要するため、
  **portal のプロジェクト .venv で実行すること**。研究用 venv(gsw4)では動かない。
"""
from __future__ import annotations

import importlib
import importlib.util  # find_spec を使うため明示的に読み込む（import importlib だけでは未解決）
import logging
import os
import sys
from pathlib import Path
from types import ModuleType
from typing import Any

from main.analysis.errors import PortalUnavailableError

logger = logging.getLogger(__name__)

# portal 側で import が必要になる依存。欠けていたら venv を間違えている。
_REQUIRED_PACKAGES = ("librosa", "mosqito", "soundfile", "numpy", "scipy")

_CACHE: dict[str, ModuleType] = {}


def resolve_portal_dir() -> Path:
    """asmr-portal のディレクトリを解決する.

    優先順位: 環境変数 ASMR_PORTAL_DIR > このリポジトリの兄弟ディレクトリ。
    """
    env = os.getenv("ASMR_PORTAL_DIR")
    candidates: list[Path] = []
    if env:
        candidates.append(Path(env).expanduser())
    # <repo>/main/analysis/portal_bridge.py -> <repo> -> 親 -> asmr-portal
    repo_root = Path(__file__).resolve().parents[2]
    candidates.append(repo_root.parent / "asmr-portal")

    for c in candidates:
        if (c / "asmr_core_logic.py").is_file():
            resolved = c.resolve()
            # 解析ワーカー(別プロセス)が portal を見つけるための引き継ぎ。
            # forkserver / spawn では親の sys.path をそのままは辿れないため環境変数で渡す。
            os.environ["_ASMR_PORTAL_DIR"] = str(resolved)
            return resolved

    tried = " / ".join(str(c) for c in candidates)
    raise PortalUnavailableError(
        "asmr-portal が見つかりません。ASMR_PORTAL_DIR を設定してください。"
        f" (探索: {tried})"
    )


def _check_runtime_packages() -> None:
    """portal のコアが要求するパッケージが現在の interpreter にあるか確認する."""
    missing = [p for p in _REQUIRED_PACKAGES if importlib.util.find_spec(p) is None]
    if missing:
        raise PortalUnavailableError(
            f"必須パッケージが見つかりません: {', '.join(missing)}。"
            " asmr-portal の .venv で実行してください"
            " (例: /home/tora/Tora/asmr-portal/.venv/bin/python)。"
            f" 現在の interpreter: {sys.executable}"
        )


def _import(name: str) -> ModuleType:
    """portal 配下のモジュールを import する(結果はキャッシュ)."""
    if name in _CACHE:
        return _CACHE[name]

    portal_dir = resolve_portal_dir()
    _check_runtime_packages()

    # portal の相対 import / .env 読み込みが成立するよう sys.path 先頭に置く。
    p = str(portal_dir)
    if p not in sys.path:
        sys.path.insert(0, p)

    try:
        mod = importlib.import_module(name)
    except Exception as e:  # noqa: BLE001 — 原因を握り潰さず文脈を添えて再送出
        raise PortalUnavailableError(
            f"asmr-portal の '{name}' を import できません: {type(e).__name__}: {e}"
            f" (portal_dir={portal_dir}, python={sys.executable})"
        ) from e

    _CACHE[name] = mod
    logger.debug("portal module loaded: %s from %s", name, portal_dir)
    return mod


def core() -> ModuleType:
    """asmr_core_logic（不可侵の音響コア）."""
    return _import("asmr_core_logic")


def batch() -> ModuleType:
    """asmr_batch_pipeline（JSON生成・R2・Supabase 等の既存配管）."""
    return _import("asmr_batch_pipeline")


def local_ai() -> ModuleType:
    """local_ai（ASR ヘルパ・音プロファイル要約）."""
    return _import("local_ai")


def analysis_params() -> dict[str, Any]:
    """portal が定義する解析パラメータを取得する.

    値をこちらで再定義せず、必ず portal の定数を読む。
    ここがズレると既存カタログと指標が比較不能になる。
    """
    b = batch()
    try:
        return {
            "sample_rate": int(b.TARGET_SR),
            "channels": int(b.TARGET_CHANNELS),
            "chunk_duration_sec": float(b.CHUNK_DURATION_SEC),
        }
    except AttributeError as e:
        raise PortalUnavailableError(
            f"asmr_batch_pipeline に期待した定数がありません: {e}."
            " portal 側の仕様変更の可能性があります。"
        ) from e


def acquire_heavy_lock():
    """portal と共有する重い処理の排他ロックを取得する.

    既存の asmr_dlsite_runner / asmr_night_runner と **同一の flock**
    (`/tmp/asmr_pipeline_heavy.lock`) を非ブロッキングで奪い合う。取れなければ
    None を返し、呼び出し側はその回をスキップする（待たない＝cron が積み上がらない）。
    これにより whisper GPU・音響解析16ワーカーが既存パイプラインと同時に走って
    RTX 5050 の VRAM / CPU を食い潰す事故を防ぐ。

    Returns
    -------
    取得できた場合はロックオブジェクト（プロセス終了まで参照を保持すること・
    OS が自動解放する）。取得できなければ None。
    """
    mod = _import("pipeline_lock")
    return mod.acquire_heavy_lock()


def load_portal_env() -> None:
    """portal の .env を読み込む（R2 / Supabase / whisper の設定）.

    既に環境変数がある場合はそちらを優先（override=False）。
    """
    portal_dir = resolve_portal_dir()
    env_path = portal_dir / ".env"
    if not env_path.is_file():
        logger.warning("portal の .env が見つかりません: %s", env_path)
        return
    try:
        from dotenv import load_dotenv

        load_dotenv(env_path, override=False)
    except Exception as e:  # noqa: BLE001
        logger.warning(".env の読み込みに失敗（続行）: %s", e)
