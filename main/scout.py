"""分析対象の自動選定（スカウト）と日本語フィルタ.

方針（ユーザー指示 2026-07-24 / 2026-07-27 改訂）:
  - **日本語作品のみ**解析する（中国語・英語・韓国語などの音声作品は除外）。
  - **最近のトレンドを優先**する。累計DL(`dl_count`)は生涯累計なので古い作品が
    構造的に有利で、実測でも上位40件に2026年の作品が1件も入らなかった。
    そこで「直近リリース群を母集団にして、そこからランキング/勢いで選ぶ」方式へ改めた。

選定の中核 — asmr.one の作品オブジェクトに埋まっている `rank` フィールド:
    [{"term":"day","category":"all","rank":2,"rank_date":"2026-05-16"},
     {"term":"week","category":"voice","rank":3,"rank_date":"2026-05-21"}, ...]
  これは **DLsite 公式ランキングの実績**そのもの。asmr.one に載っている作品にしか
  付かないので、「DLsite でランキング入り」かつ「asmr.one で解析可能」が同時に保証される。
  従来の DLsite HTML スクレイピング＋1件ずつの存在確認（50件中20件が未収載で無駄）が
  丸ごと不要になり、API 呼び出しも 56回 → 8回 に減る。

既知の制約 — **asmr.one は DLsite の新作に約2ヶ月遅れる**（2026-07-29 実測で更新）:
  当初「2026-05-15 で更新停止」と見ていたが、実際には**サイトは稼働している**。
  `order=create_date` で見ると最終追加は 2026-07-28（＝前日）だが、そこで追加される
  作品の `release` は 2026-05-22 止まりで、収載が発売から約2ヶ月遅れている
  （母集団は 62,162 件）。`rank_date` 側は最新まで更新されるので、
  「少し前の作品で今なお売れているもの」は正確に拾える。

出所の分担（ユーザー指示 2026-07-29）:
  上記の遅れは音源が手に入らない以上どうにもならないので、役割を分ける。
    - **新作** → DLsite から直接（`dlsite_new_releases.py` / `dlsite_market.py`）。
      音響解析はできないが、価格・評価・ランキング・セールは取れるので速報や
      ランキング記事の素材になる。
    - **既存の人気作・話題作** → ここ（asmr.one）。音源が取れるので**音響解析ができる**。
  したがって枠配分は「新しさの追求」ではなく **人気・話題の深掘り**に寄せる。
  `fresh`（新着の勢い）だけ意図的に据え置いてあるのは、その役割が DLsite 側へ移ったため。

判定の要:
  `work_attributes`（DLsite 由来の属性コードのカンマ列）に **`JPN` が含まれれば日本語音声**。
  中国語/英語音声作品は `JPN` を持たず `CHI`/`ENG`/`KO_KR` 等のみを持つ。実データで確認済み。
"""
from __future__ import annotations

import datetime
import logging
import re
import urllib.request
from typing import Any, Iterable, Optional

from main.network import NetworkKernel

logger = logging.getLogger(__name__)

# work_attributes 内に現れる言語コード（DLsite 属性）。
_JP_TOKEN = "JPN"
_FOREIGN_LANG_TOKENS = {
    "ENG", "CHI", "CHI_HANS", "CHI_HANT", "KO_KR", "KO",
    "SPA", "GER", "FRE", "ITA", "POR", "RUS", "THA", "VIE", "IND",
}

# 体験版・無料版の判別語。本編として成立しない作品をキューに積まないための保険
# （2026-07-24 に「無料版」「体験チケット」等が10件混入した事故の再発防止）。
_TRIAL_MARKERS = (
    "無料版", "体験版", "体験チケット", "無料作品", "お試し版", "サンプル版",
    "トライアル版", "【無料】", "(無料)", "（無料）",
)

_UA = ("Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
       "(KHTML, like Gecko) Chrome/121.0.0.0 Safari/537.36")

# 直近リリース群を取るときのページング。pageSize は 200 まで通ることを実測で確認。
_POOL_PAGE_SIZE = 200
# 【窓を広げた / 2026-09-09】8ページ(1,600件≒直近4ヶ月)では**窓の中を取り尽くして
# 供給が止まりかけていた**。実測で選定数が 89→74→68→64→53→25→25→11 と枯れ、
# rising / monthly / sfw の各枠が 0 になり、download_queue は残り1件だった。
#
# 詰まっていたのは★条件ではなく**窓の狭さ**。同日の実測（release 降順・6,000件走査）:
#
#     窓(件)   ≒月数   ★4.5/30(現行)  ★4.3/10   ★4.0/5
#      1,600     4          492         780       836
#      3,000     8        1,570       2,098     2,213
#      4,500    11        2,280       2,931     3,067
#
# 窓を 1,600→4,800 にするだけで未取得候補が 492→2,280件（4.6倍）になる。
# 一方★条件を緩めても +344件にしかならず、質を下げる割に合わない
# （dl_count 上位2,400件では★4.5/30を97%が通っており、もともとほとんど効いていない）。
#
# 解析側の能力は日50作品（12+12+10+8+8）に対し実績24作品/日で余裕があるので、
# 供給を増やせばそのまま取り込みが増える。
# リクエストは 1日8回→24回に増えるだけ（pageSize=200・間隔は不変）。
#
# 【窓をさらに広げた / 2026-09-29】4,800件（≒11ヶ月）では**未取得の候補が952件**しか
# 残っておらず、実測で **1回のスカウトが152件選んで新規は11件だけ**（141件は既にキュー）。
# SFW 枠も母数不足で 12/30 しか埋まっていなかった。download_queue は153件＝約3.5日分。
#
# 同日の実測（release 降順・18,000件を実際に走査・ライブラリ1,402件を除いた「未取得」）:
#
#     窓(件)   期間                  ★4.5/30 通過   うち未取得
#      1,600   2026-02〜2026-06            796          75
#      4,800   2025-08〜2026-06          2,350         952   ← 従来
#      8,000   2025-03〜2026-06          4,028       2,630
#     12,000   2024-09〜2026-06          6,137       4,738
#     18,000   2024-05〜2026-06          8,948       7,546   ← 今回
#
# **未取得の候補が 952 → 7,546件（7.9倍）**。★条件を緩めても 18,000件の窓で
# ★4.0/5 にして +2,696件にしかならず（前回と同じ結論＝**窓 ≫ しきい値**）、
# 質を落とす理由が無いので **しきい値は ★4.5/30 のまま据え置く**。
#
# dry-run 実測: 母集団 18,000 → 選定 **170件（全5枠が満杯・SFW も 30/30）**。
# コストは API 24→90 リクエスト/回（`network.fetch` の 0.5秒間隔で約45秒）だけで、
# **音源への負荷（`max_concurrent` 3・`work_interval` 5秒）は一切変えていない**。
#
# 【増えるのは「候補」であって「処理量」ではない】drain は 595分/日で 43〜45作品が上限。
# 広げても1日に測れる本数は増えず、**枠に入れる顔ぶれの質と、枯渇しない余裕**が増える。
_POOL_PAGES = 90         # 200×90 = 18,000 件 ≒ 直近2年分

# 勢い（DL/日）の平滑化定数。発売直後は経過日数が 1 日で分母が暴れるため加算する。
_VELOCITY_SMOOTH_DAYS = 7


# ---------------------------------------------------------------------------
# フィルタ
# ---------------------------------------------------------------------------
def is_japanese(work: dict[str, Any]) -> bool:
    """asmr.one の作品オブジェクト（works 一覧 or workInfo）が日本語音声か判定する.

    ルール:
      - `work_attributes` に `JPN` があれば日本語（他言語トークンを併記していても
        JPN 音声＋外国語字幕とみなし採用）。
      - 言語トークンがあるのに `JPN` が無ければ外国語音声 → 除外。
      - 言語トークンが1つも無い（メタ欠落）場合のみ `translation_info` を保険で見る:
        原作(is_original)かつ lang が日本語/未設定なら採用、それ以外は除外。
    """
    attrs = work.get("work_attributes")
    tokens = set()
    if isinstance(attrs, str):
        tokens = {t.strip() for t in attrs.split(",")}

    if _JP_TOKEN in tokens:
        return True
    if tokens & _FOREIGN_LANG_TOKENS:
        return False

    # 言語トークンが無い → translation_info で保険判定
    ti = work.get("translation_info") or {}
    if ti.get("is_original") and (ti.get("lang") in (None, "", "ja-jp", "ja", "JPN")):
        return True
    # 判定材料が無い場合は安全側で除外（日本語限定という指示を優先）
    return False


def _price_of(work: dict[str, Any]) -> int:
    """asmr.one 作品の価格（円）。取得できなければ 0（無料扱い）。"""
    try:
        return int(work.get("price") or 0)
    except (TypeError, ValueError):
        return 0


def is_translation(work: dict[str, Any]) -> bool:
    """翻訳版（別言語版として派生した子作品）か。原作を優先し重複を避けるために使う."""
    ti = work.get("translation_info") or {}
    return bool(ti.get("is_child"))


def looks_like_trial(work: dict[str, Any]) -> bool:
    """タイトルから体験版・無料版と判別できるか."""
    title = str(work.get("title") or "")
    return any(m in title for m in _TRIAL_MARKERS)


def _count_non_japanese_kanji(title: str) -> int:
    """日本語の漢字集合(Shift_JIS)に存在しない漢字の数。簡体字・繁体字はここで落ちる."""
    n = 0
    for ch in title:
        if not ("一" <= ch <= "鿿"):
            continue
        try:
            ch.encode("shift_jis")
        except UnicodeEncodeError:
            n += 1
    return n


def _has_kana(title: str) -> bool:
    return any("぀" <= ch <= "ヿ" for ch in title)


def has_foreign_title(work: dict[str, Any]) -> bool:
    """音声は日本語でもタイトルが中国語表記の作品か（【中日文】【日文版】系）.

    `work_attributes` の JPN は「音声が日本語」しか保証しないので、中国市場向けに
    簡体字タイトルで出品された版も通ってしまう。日本語のポータルに中国語タイトルが
    並ぶのは不自然なので弾く。

    判定: 日本語漢字集合に無い漢字を含み、かつ
      - 仮名が1文字も無い（＝日本語の題名ではない）か
      - そうした漢字が3文字以上ある（仮名混じりでも中国語表記とみなす）
    実測1037件で該当29件、日本語作品の誤検出は0件。
    """
    title = str(work.get("title") or "")
    n = _count_non_japanese_kanji(title)
    if n == 0:
        return False
    return (not _has_kana(title)) or n >= 3


def _rating_ok(work: dict[str, Any], min_rating: float, min_count: int) -> bool:
    """評価が付いていて一定以上か。評価数が少なすぎるものは判断材料が無いので落とす."""
    try:
        rate = float(work.get("rate_average_2dp") or 0.0)
        count = int(work.get("rate_count") or 0)
    except (TypeError, ValueError):
        return False
    return rate >= min_rating and count >= min_count


def passes_filters(
    work: dict[str, Any],
    *,
    require_paid: bool = True,
    exclude_trial: bool = True,
    exclude_translation: bool = True,
    exclude_foreign_title: bool = True,
    min_rating: float = 4.5,
    min_rate_count: int = 30,
) -> bool:
    """全枠共通の足切り。日本語・有料・原作・非体験版・評価水準を確認する."""
    if not is_japanese(work):
        return False
    if require_paid and _price_of(work) <= 0:
        return False
    if exclude_trial and looks_like_trial(work):
        return False
    if exclude_translation and is_translation(work):
        return False
    if exclude_foreign_title and has_foreign_title(work):
        return False
    if not _rating_ok(work, min_rating, min_rate_count):
        return False
    return True


# ---------------------------------------------------------------------------
# ランキング / 勢いのスコアリング
# ---------------------------------------------------------------------------
def rank_entries(work: dict[str, Any], *terms: str) -> list[dict[str, Any]]:
    """`rank` から指定 term のエントリを取り出す（day/week/month/total）."""
    out = []
    for e in (work.get("rank") or []):
        if not isinstance(e, dict):
            continue
        if e.get("term") in terms and isinstance(e.get("rank"), int):
            out.append(e)
    return out


def best_rank(work: dict[str, Any], *terms: str) -> Optional[tuple[int, str]]:
    """指定 term の中で最良（数値が最小）の順位と rank_date を返す.

    category は all / voice / game が混在する。どれで取った順位でも「ランキングに
    載った実績」であることに変わりはないので最小値を採る（選定用のヒューリスティック）。
    """
    es = rank_entries(work, *terms)
    if not es:
        return None
    best = min(es, key=lambda e: (e["rank"], _neg_date(e.get("rank_date"))))
    return best["rank"], str(best.get("rank_date") or "")


def _neg_date(d: Any) -> int:
    """同順位なら rank_date が新しい方を先に並べるための昇順ソートキー.

    序数の符号を反転させているので、新しい日付ほど値が小さくなる。
    パースできなければ 0（＝最古扱い）にして末尾へ送る。
    """
    try:
        return -datetime.date.fromisoformat(str(d or "")).toordinal()
    except ValueError:
        return 0


def _release_date(work: dict[str, Any]) -> Optional[datetime.date]:
    try:
        return datetime.date.fromisoformat(str(work.get("release") or "")[:10])
    except ValueError:
        return None


def velocity(work: dict[str, Any], ref: datetime.date) -> float:
    """発売からの DL/日。カタログ最新日 `ref` を基準に測る（今日ではない点に注意）.

    asmr.one のカタログは数ヶ月遅れで止まることがあるため、今日を基準にすると
    全作品の勢いが一律に薄まる。母集団の最新リリース日を現在時刻とみなす。
    """
    d = _release_date(work)
    if d is None:
        return 0.0
    age = max((ref - d).days, 0) + _VELOCITY_SMOOTH_DAYS
    try:
        return float(work.get("dl_count") or 0) / age
    except (TypeError, ValueError):
        return 0.0


def is_sfw(work: dict[str, Any]) -> bool:
    """全年齢（DLsite の /home/ 相当）か。`age_category_string` が 'general'."""
    return str(work.get("age_category_string") or "").lower() == "general"


# ---------------------------------------------------------------------------
# 母集団の取得
# ---------------------------------------------------------------------------
async def fetch_recent_pool(
    kernel: NetworkKernel, *, pages: int = _POOL_PAGES, page_size: int = _POOL_PAGE_SIZE
) -> list[dict[str, Any]]:
    """リリース降順で直近作品をまとめて取得する（母集団）.

    pageSize=200 が通るので 8 コールで 1600 件（≒直近4ヶ月）を取れる。
    1ページでも欠けると 200 件の取りこぼしになるため、失敗ページは記録して警告する。
    """
    out: list[dict[str, Any]] = []
    missed = 0
    for page in range(1, pages + 1):
        res = await kernel.fetch(
            f"/api/works?order=release&sort=desc&page={page}&pageSize={page_size}"
        )
        works = (res or {}).get("works")
        if not works:
            missed += 1
            logger.warning("直近プール: page=%d の取得に失敗（%d 件分を取りこぼし）",
                           page, page_size)
            continue
        out.extend(works)
    if out:
        logger.info("直近プール: %d 件取得（%s 〜 %s・失敗 %d ページ）",
                    len(out), out[-1].get("release"), out[0].get("release"), missed)
    else:
        logger.error("直近プール: 1件も取得できなかった（API 障害の可能性）")
    return out


async def fetch_asmrone_popular(
    kernel: NetworkKernel, limit: int, *, require_paid: bool = True, max_pages: int = 40
) -> list[dict[str, Any]]:
    """asmr.one の累計DL順で日本語作品を limit 件集める（殿堂枠）.

    累計DLは生涯累計なので古い作品が強く有利。トレンド枠には使わず、サイトの厚みを
    出すための「殿堂入り」少数枠にのみ用いる。
    require_paid=True（既定）は無料作品を除外する（DL数順は無料ほど伸びる強い偏りがある）。
    """
    out: list[dict[str, Any]] = []
    page = 1
    scanned = 0
    skipped_free = 0
    while len(out) < limit and page <= max_pages:
        res = await kernel.fetch(f"/api/works?order=dl_count&sort=desc&page={page}")
        if not res or not res.get("works"):
            break
        for w in res["works"]:
            scanned += 1
            if not is_japanese(w):
                continue
            if require_paid and _price_of(w) <= 0:
                skipped_free += 1
                continue
            out.append(w)
            if len(out) >= limit:
                break
        page += 1
    logger.info(
        "asmr.one 累計DL: %d 件（日本語・%s）/ %d 件走査 / 無料除外 %d 件",
        len(out), "有料のみ" if require_paid else "無料込み", scanned, skipped_free,
    )
    return out


# ---------------------------------------------------------------------------
# DLsite ランキング（スカウトからは切り離し・新作速報記事用に温存）
# ---------------------------------------------------------------------------
# NOTE: 2026-07-27 以降、run_scout はこれらを呼ばない。
#   理由: DLsite の当日ランキングには asmr.one 未収載の新作（発売から数ヶ月以内）が
#   大半を占め、キューに積んでも解析できないため（実測で50件中20件が未収載）。
#   ただし「新作速報」記事の素材取得には DLsite 側の最新ランキングが必要なので、
#   関数はそのまま残してある。記事パイプラインから呼び出して使うこと。
def _dlsite_ranking_url(nsfw: bool, order: str, per_page: int) -> str:
    """DLsite の作品検索(fsr)で音声×ASMR×指定順のランキングURLを組み立てる.

    portal の asmr_hot_trends.dlsite_ranking と同じ fsr 方式。SFW は /home/、
    NSFW は /maniax/ + sex_category=male。`[0]` は %5B0%5D にエンコードする。
    """
    if nsfw:
        base = "https://www.dlsite.com/maniax/fsr/=/language/jp/sex_category%5B0%5D/male/"
    else:
        base = "https://www.dlsite.com/home/fsr/=/language/jp/"
    return (
        f"{base}work_category%5B0%5D/doujin/order%5B0%5D/{order}/"
        f"work_type_category%5B0%5D/audio/keyword/ASMR/per_page/{per_page}/show_type/1"
    )


def fetch_dlsite_ranking(nsfw: bool, limit: int, order: str = "trend") -> list[str]:
    """DLsite ランキングから RJ コードを順序保持で抽出する（軽量 urllib GET）.

    スカウトでは未使用（上の NOTE 参照）。新作速報記事の素材取得用に維持している。

    Returns: RJ コードのリスト（ランキング上位順）。取得失敗時は空。
    """
    url = _dlsite_ranking_url(nsfw, order, max(limit, 30))
    try:
        req = urllib.request.Request(url, headers={"User-Agent": _UA, "Accept-Language": "ja"})
        with urllib.request.urlopen(req, timeout=25) as r:
            html = r.read().decode("utf-8", errors="replace")
    except Exception as e:  # noqa: BLE001
        logger.warning("DLsite ランキング取得失敗（%s・スキップ）: %s",
                       "NSFW" if nsfw else "SFW", str(e)[:160])
        return []

    seen: set[str] = set()
    out: list[str] = []
    for m in re.finditer(r'product_id/(RJ\d{6,10})\.html', html):
        rj = m.group(1).upper()
        if rj in seen:
            continue
        seen.add(rj)
        out.append(rj)
        if len(out) >= limit:
            break
    logger.info("DLsite %s ランキング: %d 件抽出", "NSFW" if nsfw else "SFW", len(out))
    if not out:
        logger.info("DLsite %s: 抽出0件（ページ構造変化の可能性）", "NSFW" if nsfw else "SFW")
    return out


async def _exists_and_japanese(kernel: NetworkKernel, rj: str) -> Optional[dict[str, Any]]:
    """RJ が asmr.one に存在し日本語なら workInfo を返す。無ければ None.

    スカウトでは未使用（rank フィールド方式に移行したため）。新作速報記事で
    「この新作は asmr.one で解析可能か」を判定したいときに使う。
    """
    meta = await kernel.fetch(f"/api/workInfo/{rj}")
    if not meta:
        return None  # asmr.one に存在しない（404）or 取得不可
    return meta if is_japanese(meta) else None


# ---------------------------------------------------------------------------
# 枠配分による選定
# ---------------------------------------------------------------------------
# 枠ごとの優先度ベース。キュー内の並び順を決める（手動投入=0 より必ず上）。
_SLOT_PRIORITY = {
    "rising": 200,    # 急上昇（日間/週間ランキング）
    "sfw": 170,       # 全年齢の人気（母数が薄いので専用枠で確保する）
    "monthly": 150,   # 月間ランキング
    "fresh": 130,     # 新着の勢い（DL/日）
    "classic": 100,   # 殿堂（累計DL）
}


def _code_of(work: dict[str, Any]) -> str:
    return str(work.get("source_id") or work.get("id") or "").upper()


def select_slots(
    pool: list[dict[str, Any]],
    classic_pool: list[dict[str, Any]],
    *,
    rising: int = 30,
    monthly: int = 25,
    fresh: int = 10,
    classic: int = 15,
    sfw: int = 20,
    require_paid: bool = True,
    exclude_trial: bool = True,
    exclude_foreign_title: bool = True,
    min_rating: float = 4.5,
    min_rate_count: int = 30,
    known: set[str] | None = None,
) -> list[tuple[dict[str, Any], str, int]]:
    """母集団から枠ごとに作品を選ぶ。返り値は (work, slot, 枠内順位).

    同じ作品が複数枠に該当することは多い（急上昇かつ月間1位など）。先に処理した
    枠が取り、後続の枠は次点に回す。これで合計件数が枠の合計を下回らない。

    【`known`（取得済み）は選定の"前"に除く / 2026-08-18 修正】
    以前は枠ごとに上位を選んでから、キュー投入の直前で「ライブラリ済み」を捨てていた。
    ランキングは日々ほとんど動かないので、**毎回同じ上位100件が選ばれ、その全部が
    取得済みとして捨てられ、新規キューが永久に0件になる**。実測では
    「母集団1600件 → 選定100件 → 新規キュー0件」が12回連続し、
    **DLsite の新規取り込みが7日間ゼロ**になっていた（母集団の残り約1,390件は
    一度も検討されない）。除外を先に持ってくれば、枠は自動で次点へ降りていく。
    """
    def ok(w):
        return passes_filters(
            w, require_paid=require_paid, exclude_trial=exclude_trial,
            exclude_foreign_title=exclude_foreign_title,
            min_rating=min_rating, min_rate_count=min_rate_count,
        )

    known = known or set()
    passed = [w for w in pool if ok(w)]
    # 基準日は「母集団の最新リリース」なので、取得済みを除く前に決める
    # （除いた後だと日付がぶれて velocity の計算が揺れる）。
    ref = max((d for d in (_release_date(w) for w in passed) if d),
              default=datetime.date.today())
    cands = [w for w in passed if (_code_of(w) or "") not in known]
    logger.info("母集団: %d 件中 %d 件が足切り通過 → 取得済み %d 件を除いて %d 件が候補（基準日 %s）",
                len(pool), len(passed), len(passed) - len(cands), len(cands), ref)

    taken: set[str] = set()
    picked: list[tuple[dict[str, Any], str, int]] = []

    def take(slot: str, ordered: Iterable[dict[str, Any]], cap: int) -> None:
        if cap <= 0:
            return
        n = 0
        for w in ordered:
            code = _code_of(w)
            if not code or code in taken:
                continue
            taken.add(code)
            picked.append((w, slot, n))
            n += 1
            if n >= cap:
                break
        logger.info("  枠 %-8s %d/%d 件", slot, n, cap)

    # 1) 急上昇: 日間・週間ランキングの上位。同順位なら rank_date が新しい方。
    rising_pool = [(w, best_rank(w, "day", "week")) for w in cands]
    rising_pool = [(w, r) for w, r in rising_pool if r]
    rising_pool.sort(key=lambda t: (t[1][0], _neg_date(t[1][1])))
    take("rising", (w for w, _ in rising_pool), rising)

    # 2) SFW（全年齢）: 母数が薄いので専用枠。ランキング実績→勢いの順で並べる。
    sfw_pool = [w for w in cands if is_sfw(w)]
    sfw_pool.sort(key=lambda w: (
        (best_rank(w, "week", "month") or (10**6, ""))[0], -velocity(w, ref)
    ))
    take("sfw", sfw_pool, sfw)

    # 3) 月間: 月間ランキングの上位。急上昇ほど瞬発的でなく、腰の据わった人気を拾う。
    monthly_pool = [(w, best_rank(w, "month")) for w in cands]
    monthly_pool = [(w, r) for w, r in monthly_pool if r]
    monthly_pool.sort(key=lambda t: (t[1][0], _neg_date(t[1][1])))
    take("monthly", (w for w, _ in monthly_pool), monthly)

    # 4) 新着の勢い: ランキングに載っていなくても DL/日 が高い作品を拾う。
    fresh_pool = sorted(cands, key=lambda w: -velocity(w, ref))
    take("fresh", fresh_pool, fresh)

    # 5) 殿堂: 累計DL順。母集団（直近）とは別クエリなので古い作品が入る。
    classic_ok = [w for w in classic_pool if ok(w) and (_code_of(w) or "") not in known]
    take("classic", classic_ok, classic)

    return picked


# ---------------------------------------------------------------------------
# スカウト本体
# ---------------------------------------------------------------------------
async def run_scout(
    kernel: NetworkKernel,
    db,
    *,
    rising: int = 30,
    monthly: int = 25,
    fresh: int = 10,
    classic: int = 15,
    sfw: int = 20,
    pages: int = _POOL_PAGES,
    require_paid: bool = True,
    exclude_trial: bool = True,
    exclude_foreign_title: bool = True,
    min_rating: float = 4.5,
    min_rate_count: int = 30,
    dry_run: bool = False,
) -> dict[str, Any]:
    """トレンド優先で対象を集めてキューへ投入する（冪等・日本語限定）.

    手順:
      1. リリース降順で直近作品をまとめて取得（8コール／1600件）
      2. 殿堂枠のぶんだけ累計DL順も取得
      3. 枠ごとに選定（急上昇 / SFW / 月間 / 新着勢い / 殿堂）
      4. ライブラリ済みを除いてキューへ投入。枠と枠内順位から priority を決める

    dry_run=True ならキューに触れず選定結果だけ返す（確認用）。

    Returns: 集計 dict。`picked` に選定内訳を含む。
    """
    pool = await fetch_recent_pool(kernel, pages=pages)

    classic_pool: list[dict[str, Any]] = []
    if classic > 0:
        # 足切り（評価・有料・原作）で落ちる分を見込んで多めに取る。
        classic_pool = await fetch_asmrone_popular(
            kernel, classic * 4, require_paid=require_paid
        )

    # 取得済み（ライブラリ）を先に集めて選定へ渡す。**ここを渡さないと枠が進まない**。
    known_codes = {c for c in (_code_of(w) for w in pool) if c and db.get_work(c)}
    known_codes |= {c for c in (_code_of(w) for w in classic_pool) if c and db.get_work(c)}
    # 恒久失敗（音源が壊れている等）として外した作品も候補から除く。
    # これが無いと、キューから落としても次のスカウトが同じ作品をまた拾う。
    known_codes |= db.dead_work_ids()

    picked = select_slots(
        pool, classic_pool,
        rising=rising, monthly=monthly, fresh=fresh, classic=classic, sfw=sfw,
        require_paid=require_paid, exclude_trial=exclude_trial,
        exclude_foreign_title=exclude_foreign_title,
        min_rating=min_rating, min_rate_count=min_rate_count,
        known=known_codes,
    )

    stats: dict[str, Any] = {
        "pool": len(pool), "selected": len(picked),
        "queued": 0, "skipped_in_library": 0, "already_queued": 0,
        "by_slot": {}, "picked": [],
    }

    existing_queue = {row["rj_id"] for row in db.queue_get_all()}

    for work, slot, rank_in_slot in picked:
        code = _code_of(work)
        stats["by_slot"][slot] = stats["by_slot"].get(slot, 0) + 1
        stats["picked"].append({
            "code": code, "slot": slot, "release": work.get("release"),
            "price": _price_of(work), "dl": work.get("dl_count"),
            "rate": work.get("rate_average_2dp"), "sfw": is_sfw(work),
            "title": str(work.get("title") or "")[:60],
        })
        if db.get_work(code):
            stats["skipped_in_library"] += 1
            continue
        if dry_run:
            continue
        db.queue_add(code, priority=max(1, _SLOT_PRIORITY.get(slot, 50) - rank_in_slot))
        if code in existing_queue:
            stats["already_queued"] += 1
        else:
            stats["queued"] += 1

    logger.info("スカウト完了: 選定 %d 件 / 新規キュー %d 件 / 枠内訳 %s",
                stats["selected"], stats["queued"], stats["by_slot"])

    # 【枯渇を黙って続けない / 2026-08-18】母集団（直近リリース）を取り尽くすと
    # 新規キューが 0 のまま静かに止まる。**エラーではないので誰も気づけない**
    # （実測でそれが12日続き、DLsite の取り込みが7日間ゼロになった）。
    # 目印になる1行を必ず出し、`asmr_weekly_report.py` がこれを拾って警告する。
    if not dry_run and stats["queued"] == 0:
        logger.warning(
            "SCOUT_STARVED: 新規キュー0件。母集団 %d 件を取り尽くした可能性があります。"
            "`--scout-pages` を増やすか、しきい値（--scout-min-rating / "
            "--scout-min-rate-count）の見直しを検討してください。", stats["pool"])
    return stats
