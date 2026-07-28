"""音源フォーマットの選択方針.

方針（ユーザー決定 2026-07-23）:
    WAV / FLAC を優先し、**どちらも存在しない場合に限り** MP3 等の非可逆で処理する。

理由:
    Centroid（スペクトル重心）と Sharpness は高域成分に直接依存するため、
    非可逆圧縮の高域ロールオフが値を押し下げる。可逆と非可逆を無自覚に混在させると
    既存カタログとの比較が成立しなくなる。そこで
      - 可逆が1つでもあれば必ず可逆を採る
      - 非可逆で処理した場合は source_format に記録し、後から識別できるようにする
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Iterable, Sequence

logger = logging.getLogger(__name__)

# 優先順位（小さいほど優先）。可逆を上位に固定する。
LOSSLESS_FORMATS: tuple[str, ...] = ("wav", "flac")
LOSSY_FORMATS: tuple[str, ...] = ("m4a", "mp3", "ogg", "opus", "aac")

_PRIORITY: dict[str, int] = {
    **{ext: i for i, ext in enumerate(LOSSLESS_FORMATS)},
    **{ext: len(LOSSLESS_FORMATS) + i for i, ext in enumerate(LOSSY_FORMATS)},
}
_UNKNOWN_PRIORITY = 999


def ext_of(name: str) -> str:
    return Path(name).suffix.lstrip(".").lower()


def is_lossless(name: str) -> bool:
    return ext_of(name) in LOSSLESS_FORMATS


def priority_of(name: str) -> int:
    return _PRIORITY.get(ext_of(name), _UNKNOWN_PRIORITY)


def is_supported(name: str) -> bool:
    return priority_of(name) != _UNKNOWN_PRIORITY


def select_tracks(tracks: Sequence[Any]) -> tuple[list[Any], dict[str, Any]]:
    """同一ステム（同じ内容の別フォーマット）から 1 本ずつ選び出す.

    Parameters
    ----------
    tracks:
        `title`(ファイル名) と `type` を持つオブジェクト列（TrackItem を想定）。

    Returns
    -------
    (selected, report)
        selected: 採用したトラック（元の順序を保つ）
        report:   {"lossless": n, "lossy": n, "skipped": [...], "lossy_titles": [...]}
    """
    audio = [t for t in tracks if getattr(t, "type", None) == "audio"]

    groups: dict[str, list[Any]] = {}
    unsupported: list[str] = []
    for t in audio:
        title = getattr(t, "title", "") or ""
        if not is_supported(title):
            unsupported.append(title)
            continue
        groups.setdefault(Path(title).stem, []).append(t)

    order = {id(t): i for i, t in enumerate(audio)}
    selected: list[Any] = []
    lossy_titles: list[str] = []

    for _stem, group in groups.items():
        # 可逆が1つでもあれば可逆。無ければ非可逆の中で最上位。
        group.sort(key=lambda t: (priority_of(getattr(t, "title", "")), order.get(id(t), 0)))
        chosen = group[0]
        selected.append(chosen)
        if not is_lossless(getattr(chosen, "title", "")):
            lossy_titles.append(getattr(chosen, "title", ""))

    selected.sort(key=lambda t: order.get(id(t), 0))

    report = {
        "lossless": len(selected) - len(lossy_titles),
        "lossy": len(lossy_titles),
        "lossy_titles": lossy_titles,
        "skipped_unsupported": unsupported,
    }

    if unsupported:
        logger.warning("非対応フォーマットを除外: %s", ", ".join(sorted(set(unsupported))[:5]))
    if lossy_titles:
        logger.warning(
            "可逆音源が無いため非可逆で処理します（%d 本）。"
            " Centroid / Sharpness は可逆音源と直接比較しないこと: %s",
            len(lossy_titles), ", ".join(lossy_titles[:3]),
        )
    return selected, report


def source_format_label(titles: Iterable[str]) -> str:
    """作品単位の音源種別ラベル（DB 記録用）: lossless / lossy / mixed."""
    exts = {ext_of(t) for t in titles if t}
    if not exts:
        return "unknown"
    has_ll = bool(exts & set(LOSSLESS_FORMATS))
    has_ly = bool(exts & set(LOSSY_FORMATS))
    if has_ll and has_ly:
        return "mixed"
    return "lossless" if has_ll else "lossy"
