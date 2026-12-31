"""Self-contained, zero-4xx incremental Bilibili & YouTube web-source recall sync.

Designed for dual-runner closed-loop automation with ZERO local-machine dependencies:
  - `sync-youtube` runs on GitHub Actions (`YOUTUBE_API_KEY` secret) over curated official
    distributor channels (`manifest/sources/yt_channels.json`) + `bangumi-data` mappings.
  - `sync-bilibili` runs on a domestic residential IP runner (`old-win10`, `trust_env=False`)
    over Bilibili's official JP PGC index + `bangumi-data` exact `md` map + Page 1 of curated
    T1-T3 anime UP spaces (`manifest/sources/bili_ups.json`) with WBI signing & 4xx breaker.

Outputs canonical Schema v3 `{item_id: [web_source_dict, ...]}` JSON deltas compatible with
`anime-index import-web` for conflict-free monotonic merging.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import os
import random
import re
import tempfile
import time
import urllib.parse
import xml.etree.ElementTree as ET
from collections import Counter, defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

from .catalog import CatalogItem, is_item_nsfw, is_unaired, parse_iso_date
from .episodes import VALID_EP_KEY_RE, _extract_title_ignore_nums, extract_episode_key
from .rules import extract_season_num, fold_cjk
from .store import load_all_manifest_records

DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/136.0.0.0 Safari/537.36"
)

BANGUMI_DATA_URLS = (
    "https://cdn.jsdelivr.net/npm/bangumi-data@0.3/dist/data.json",
    "https://unpkg.com/bangumi-data@0.3/dist/data.json",
)

MIXIN_KEY_ENC_TAB = [
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35, 27, 43, 5, 49,
    33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13, 37, 48, 7, 16, 24, 55, 40,
    61, 26, 17, 0, 1, 60, 51, 30, 4, 22, 25, 54, 21, 56, 59, 6, 63, 57, 62, 11,
    36, 20, 34, 44, 52,
]

_ISO_DUR_RE = re.compile(r"^PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?$")
_YEAR_IN_TITLE_RE = re.compile(r"\b(19[5-9]\d|20[0-2]\d)\b")
_MOVIE_MARKER_RE = re.compile(r"(?:剧场版|劇場版|电影版|電影版|\bmovie\b|\bfilm\b)", re.I)
_OVA_MARKER_RE = re.compile(r"(?:\bova\b|\boad\b)", re.I)

_NOISE_TAG_RE = re.compile(
    r"(?:【[^】]{1,24}】|\[[^\]]{1,24}\]|（[^）]{1,24}）|\([^)]{1,24}\))",
)
_UPLOAD_SUFFIX_RE = re.compile(
    r"(?:\b(?:4k|2k|1080p|720p|60fps|bdrip|webrip|dvdrip|hevc|x264|x265|raw|sub|dub|eng\s*sub|cn\s*sub|multi\s*sub|full\s*episodes?|full\s*movie)\b"
    r"|超清|高清|蓝光|藍光|未删减|未刪減|无修|無修|中字|中文字幕|双语字幕|雙語字幕|简繁|簡繁|全\s*\d+\s*[话集話]|全集|合集|完结|完結|重制版|高码率|60帧|60幀)",
    re.I,
)

NEG_NON_FULL_RE = re.compile(
    r"(?:\b(?:pv|cm|op|ed|ost|bgm|amv|mad|mmv|mmd|gm?v|reaction|review|trailer|teaser|preview|opening|ending|soundtrack|karaoke|cover|parody|lyrics?|remix|mashup|piano|guitar|live|concert|gameplay|walkthrough|let'?s\s*play|speedrun|short\s*clip|highlight|recap|summary|explained|top\s*\d+|working\s*title)\b"
    r"|预告|預告|先导|特报|特報|宣传片|宣傳片|片头|片尾|主题曲|主題曲|插曲|配乐|原声|翻唱|演奏|鬼畜|混剪|踩点|手书|手書|静止画|解说|解說|杂谈|雜談|吐槽|盘点|盤點|科普|解析|漫评|影评|推荐|安利|速看|一口气看|几分钟看|万字拆解|万字解析|深度拆解|深度解读|拉片|副音轨|配音花絮|配音现场|三[只隻]配音|声优配音|聲優配音|アフレコ|behind\s+the\s+scenes|实况|實況|游戏攻略|試玩|试玩|抽卡|开箱|開箱|手办|手辦|名场面|高燃|切片|剪辑|剪輯|花絮|访谈|訪談|发布会|發布會|生放送|广播|廣播|朗读|朗讀|有声书|有声轻小说|有聲書|有聲輕小說|剧情全流程|全路线流程|充电专场|充电点播|纯享版|结局中文字幕|【日剧】|【美剧】|【韩剧】|【德剧】|【泰剧】|【韩百】|泣ける話|涙腺崩壊|感動の実話|ゆっくり解説|ずんだもん|ノンクレジット|非公式|解説|感想|レビュー|見たわ|見てみた|語ってみた|制作決定|制作决定|本編冒頭|冒頭映像|発売記念|デモムービー|ＰＶ|制作風景|メイキング|舞台裏|ボイスコミック|海外の反応)",
    re.I,
)

NEG_MV_CM_RE = re.compile(
    r"(?:\b(?:reaction|review|karaoke|piano|guitar|gameplay|walkthrough|explained|lyric\s*video|lyrics?|parody|cover|acoustic\s*ver|live\s*ver|nightcore|8d\s*audio|slowed|reverb|instrumental|off\s*vocal|special\s*mv|remix|mashup|fandub)\b"
    r"|翻唱|演奏|解说|解說|杂谈|雜談|吐槽|盘点|影评|反应|反應|实况|配音花絮|三[只隻]配音|泣ける話|涙腺崩壊|感動の実話|朗読|ゆっくり解説|解説|感想|レビュー|スペシャル\s*MV|コラボ\s*MV|アニメ\s*MV|歌ってみた|弾いてみた|デモムービー)",
    re.I,
)

NON_EP_ITEM_RE = re.compile(
    r"(?:\b(?:pv|cm|trailer|teaser|preview|opening|ending|non-?credit|creditless|op\b|ed\b|ost|bgm|soundtrack|interview|digest|recap|special\s*clip|highlight|shorts?)\b|予告|特報|预告|先导|片头|片尾|片頭|花絮|访谈|訪談|總集篇|总集篇|ノンクレジット|番宣|精華|精华|搶先看|抢先看)",
    re.I,
)

MEMBERS_ONLY_RE = re.compile(
    r"(?:MEMBERS?\s*ONLY|会员专区|會員專區|會員限定|会员限定|✨\s*VIP|【VIP】|ULTRA\s*ONLY)",
    re.I,
)

DECOY_SP_PART_RE = re.compile(
    r"(?:^(?:op|ed|pv|cm|sp\d*|ova\d*|oad\d*|ncop|nced|trailer|teaser|preview|bonus|extra|menu|endcard)$|跳过|风景|防和谐|占位|预告|花絮|特典|访谈|宣传|片头|片尾|无字幕|配音花絮|总集篇)",
    re.I,
)

SKIP_YT_PLAYLIST_RE = re.compile(
    r"(?:\b(?:pv|cm|trailer|teaser|op\b|ed\b|ost|music|soundtrack|shorts?|clips?|highlights?|live|stream|event|radio|podcast|interview|making|reaction)\b|预告|預告|精華|精华|花絮|片段|名場面|名场面|片頭|片尾|主題曲|主题曲|原聲帶|原声带|直播|聲優|声优|訪談|访谈|搶先看|抢先看|宣傳|宣传|音樂|音乐)",
    re.I,
)

PROMO_ONLY_YT_CH_RE = re.compile(
    r"(?:crunchyroll|アニプレックス|aniplex|京アニ|kyoani|kadokawa|toho\s*animation|pony\s*canyon|ぽにきゃん|nbcuniversal|mappa|shochiku|松竹|bandaichannel|バンダイチャンネル)",
    re.I,
)

DANMAKU_DEFECT_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("speed_altered", re.compile(r"(?:加速了|倍速了|放太快|语速好快|鬼畜加速|2倍速|1\.5倍速|原速在哪|调慢|变声了)")),
    ("cropped_or_mirror", re.compile(r"(?:镜像了|画面反了|左右反了|裁剪了|切边了|画中画|小窗口|遮挡太大)")),
    ("incomplete_or_missing", re.compile(r"(?:少了第?\d+|缺了?第?\d+|怎么没了|怎么跳集|跳集了|不完整|只有一半|后面没了|漏了一集|断更了)")),
    ("fake_or_wrong", re.compile(r"(?:挂羊头|假片|骗人的|标题党|不是正片|放错番了|货不对板|点进来被骗)")),
    ("audio_desync", re.compile(r"(?:音画不同步|声音延迟|没声音|无声版|静音了)")),
]


def norm_title(s: str) -> str:
    """Fold Traditional->Simplified CJK, lowercase, and strip punctuation/spaces."""
    if not s:
        return ""
    folded = fold_cjk(s).lower()
    return re.sub(r"[^a-z0-9\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]+", "", folded)


def norm_title_no_year(s: str) -> str:
    if not s:
        return ""
    stripped = re.sub(r"\b(?:19[5-9]\d|20[0-2]\d)\b", "", s)
    return norm_title(stripped)


def clean_upload_title(raw: str) -> str:
    s = str(raw or "")
    s = re.sub(r"<[^>]+>", "", s)
    s = _NOISE_TAG_RE.sub(" ", s)
    s = _UPLOAD_SUFFIX_RE.sub(" ", s)
    return re.sub(r"\s+", " ", s).strip()


def parse_iso8601_duration(dur: str | None) -> int | None:
    if not dur:
        return None
    m = _ISO_DUR_RE.match(str(dur).strip())
    if not m:
        return None
    h = int(m.group(1) or 0)
    mi = int(m.group(2) or 0)
    sec = int(m.group(3) or 0)
    return h * 3600 + mi * 60 + sec


def parse_bili_length_sec(length: Any) -> int:
    if isinstance(length, (int, float)):
        return int(length)
    parts = str(length or "").strip().split(":")
    try:
        if len(parts) == 2:
            return int(parts[0]) * 60 + int(parts[1])
        if len(parts) == 3:
            return int(parts[0]) * 3600 + int(parts[1]) * 60 + int(parts[2])
    except Exception:
        pass
    return 0


def audit_danmaku_xml(xml_bytes: bytes) -> tuple[bool, list[str]]:
    """Return `(passed, veto_reasons)` based on crowd defect reports in Bilibili danmaku XML."""
    if not xml_bytes:
        return True, []
    try:
        root = ET.fromstring(xml_bytes)
    except Exception:
        return True, []
    counts: Counter[str] = Counter()
    for elem in root.iter("d"):
        txt = (elem.text or "").strip()
        if not txt:
            continue
        for code, pat in DANMAKU_DEFECT_PATTERNS:
            if pat.search(txt):
                counts[code] += 1
    vetos = [f"{code}:{cnt}" for code, cnt in counts.items() if cnt >= 2]
    return (len(vetos) == 0), vetos


@dataclass
class BangumiDataIndex:
    """Authoritative cross-site mappings fetched from public `bangumi-data` JSON."""
    bili_cn_md_to_bgm: dict[str, int]
    bili_hk_md_to_bgm: dict[str, int]
    yt_playlists_by_bgm: dict[int, list[dict[str, str]]]
    extra_aliases_by_bgm: dict[int, list[str]]


def fetch_bangumi_data(proxy_url: str | None = None, *, trust_env: bool = True) -> BangumiDataIndex:
    """Best-effort fetch of public `bangumi-data` JSON for exact Bili `md` / YT playlist IDs & TW/HK aliases."""
    bili_cn: dict[str, int] = {}
    bili_hk: dict[str, int] = {}
    yt_pls: dict[int, list[dict[str, str]]] = defaultdict(list)
    aliases: dict[int, list[str]] = defaultdict(list)

    data: dict[str, Any] | None = None
    client_kwargs: dict[str, Any] = {
        "timeout": httpx.Timeout(25.0, connect=10.0),
        "follow_redirects": True,
        "headers": {"User-Agent": DEFAULT_UA},
        "trust_env": trust_env,
    }
    if proxy_url:
        client_kwargs["proxy"] = proxy_url

    with httpx.Client(**client_kwargs) as client:
        for url in BANGUMI_DATA_URLS:
            try:
                r = client.get(url)
                if r.status_code == 200:
                    obj = r.json()
                    if isinstance(obj, dict) and isinstance(obj.get("items"), list):
                        data = obj
                        break
            except Exception:
                continue

    if not data:
        return BangumiDataIndex(bili_cn, bili_hk, dict(yt_pls), dict(aliases))

    for item in data.get("items") or []:
        sites = item.get("sites") or []
        bgm_id: int | None = None
        for s in sites:
            if s.get("site") == "bangumi" and str(s.get("id") or "").isdigit():
                bgm_id = int(s["id"])
                break
        if bgm_id is None:
            continue

        # Collect zh-Hans / zh-Hant / en / ja titles as extra aliases
        tr = item.get("titleTranslate") or {}
        if item.get("title"):
            aliases[bgm_id].append(str(item["title"]))
        for lang_vals in tr.values():
            if isinstance(lang_vals, list):
                for v in lang_vals:
                    if isinstance(v, str) and v.strip():
                        aliases[bgm_id].append(v.strip())

        for s in sites:
            st = str(s.get("site") or "")
            sid = str(s.get("id") or "").strip()
            if not sid:
                continue
            if st == "bilibili" and sid.isdigit():
                bili_cn[sid] = bgm_id
            elif st == "bilibili_hk_mo_tw" and sid.isdigit():
                bili_hk[sid] = bgm_id
            elif st in ("muse_tw", "muse_hk", "ani_one", "ani_one_asia") and sid.startswith("PL"):
                yt_pls[bgm_id].append({
                    "playlist_id": sid,
                    "site": st,
                    "region": "TW" if st == "muse_tw" else ("HK/MO" if st == "muse_hk" else "SEA"),
                })

    return BangumiDataIndex(bili_cn, bili_hk, dict(yt_pls), dict(aliases))


@dataclass(slots=True)
class _WebSubject:
    item: CatalogItem
    bgm_id: int
    season_num: int | None
    is_mv_cm: bool
    is_short_ep: bool


class WebTitleCatalog:
    """In-memory competitive Bangumi title matcher built directly from `manifest/catalog.jsonl.gz`."""

    def __init__(
        self,
        catalog: list[CatalogItem],
        *,
        extra_aliases_by_bgm: dict[int, list[str]] | None = None,
        today: _dt.date | None = None,
    ) -> None:
        self.today = today or _dt.date.today()
        self.subjects: dict[int, _WebSubject] = {}
        self.exact_index: dict[str, list[tuple[int, int]]] = defaultdict(list)
        self.substring_keys: list[tuple[str, list[tuple[int, int]]]] = []
        self._gram3_to_keys: dict[str, list[int]] = defaultdict(list)

        extra_map = extra_aliases_by_bgm or {}
        for it in catalog:
            if is_item_nsfw(it) or is_unaired(it, today=self.today):
                continue
            genres_set = set(it.genres)
            is_mv_cm = bool(genres_set & {"短片", "MV", "CM", "广告"}) or (
                it.platform == "其他" and bool(re.search(r"\b(?:mv|cm|pv|music\s*video)\b", it.title + " " + it.orig, re.I))
            )
            is_short_ep = bool(genres_set & {"泡面番", "短片"})
            snum = extract_season_num(it.title) or extract_season_num(it.orig)
            ws = _WebSubject(
                item=it,
                bgm_id=it.bgm_id,
                season_num=snum,
                is_mv_cm=is_mv_cm,
                is_short_ep=is_short_ep,
            )
            self.subjects[it.bgm_id] = ws

            seen_k: set[str] = set()
            prim_names = [it.title, it.orig]
            sec_names = list(it.aliases) + list(extra_map.get(it.bgm_id) or ())
            for raw, is_prim in [(x, 1) for x in prim_names] + [(x, 0) for x in sec_names]:
                if not raw:
                    continue
                for k in (norm_title(raw), norm_title_no_year(raw)):
                    if not k or len(k) < 2 or k.isdigit() or k in seen_k:
                        continue
                    seen_k.add(k)
                    self.exact_index[k].append((it.bgm_id, is_prim))

        sub_list: list[tuple[str, list[tuple[int, int]]]] = []
        for k, vals in self.exact_index.items():
            cjk = sum(1 for ch in k if "\u4e00" <= ch <= "\u9fff" or "\u3040" <= ch <= "\u30ff" or "\uac00" <= ch <= "\ud7af")
            if (cjk >= 4) or (cjk == 0 and len(k) >= 9) or (1 <= cjk <= 3 and len(k) >= 6):
                sub_list.append((k, vals))
        sub_list.sort(key=lambda kv: len(kv[0]), reverse=True)
        self.substring_keys = sub_list
        for idx, (k, _) in enumerate(self.substring_keys):
            if len(k) >= 3:
                self._gram3_to_keys[k[:3]].append(idx)

    def expected_min_ep_dur(self, ws: _WebSubject) -> int:
        if ws.is_mv_cm:
            return 30
        if ws.is_short_ep:
            return 90
        plat = ws.item.platform
        if plat == "剧场版":
            return 2400
        if plat == "TV":
            return 600
        if plat in ("OVA", "WEB"):
            return 240
        return 120

    def is_negative_title(self, raw_title: str, ws: _WebSubject) -> bool:
        if ws.is_mv_cm:
            return bool(NEG_MV_CM_RE.search(raw_title))
        return bool(NEG_NON_FULL_RE.search(raw_title))

    def _season_compatible(self, cand_season: int | None, ws: _WebSubject, matched_key: str) -> bool:
        subj_season = ws.season_num
        key_has_season = extract_season_num(matched_key) is not None
        if cand_season is not None and cand_season >= 2:
            return subj_season == cand_season
        if cand_season == 1:
            return not (subj_season is not None and subj_season >= 2)
        if subj_season is not None and subj_season >= 2:
            if key_has_season:
                return True
            if len(matched_key) >= 7:
                base_stripped = re.sub(
                    r"(?:第[2-9一二三四五六七八九十]+[季期部]|season\s*[2-9]|2nd|3rd|4th|ii|iii|iv)$",
                    "",
                    norm_title(ws.item.title),
                )
                return matched_key != base_stripped
            return False
        return True

    def match_title(
        self,
        raw_title: str,
        *,
        require_unambiguous: bool = True,
    ) -> tuple[_WebSubject, str, float] | None:
        if not raw_title or not raw_title.strip():
            return None
        cleaned = clean_upload_title(raw_title)
        cand_season = extract_season_num(raw_title) or extract_season_num(cleaned)
        cand_years = [int(y) for y in _YEAR_IN_TITLE_RE.findall(raw_title)]
        cand_is_movie = bool(_MOVIE_MARKER_RE.search(raw_title))
        cand_is_ova = bool(_OVA_MARKER_RE.search(raw_title))

        candidate_cands: list[tuple[_WebSubject, str, int, int]] = []
        seen_bids: set[int] = set()

        exact_probes: list[str] = []
        for s_probe in (cleaned, raw_title):
            for k in (norm_title(s_probe), norm_title_no_year(s_probe)):
                if k and k not in exact_probes:
                    exact_probes.append(k)
        for bm in re.findall(r"[「『《【]([^」』》】]{2,50})[」』》】]", raw_title):
            for k in (norm_title(bm), norm_title_no_year(bm)):
                if k and k not in exact_probes:
                    exact_probes.append(k)
        for seg in re.split(r"\s*[/|｜]\s*", cleaned):
            seg = seg.strip()
            if seg and seg != cleaned:
                for k in (norm_title(seg), norm_title_no_year(seg)):
                    if k and k not in exact_probes:
                        exact_probes.append(k)

        for k in exact_probes:
            for bid, is_prim in self.exact_index.get(k, ()):
                if bid in seen_bids:
                    continue
                ws = self.subjects[bid]
                if self.is_negative_title(raw_title, ws):
                    continue
                if not self._season_compatible(cand_season, ws, k):
                    continue
                seen_bids.add(bid)
                candidate_cands.append((ws, k, 2 + is_prim, len(k)))

        norm_raw = norm_title(raw_title)
        norm_clean = norm_title(cleaned) or norm_raw
        if len(norm_clean) >= 4:
            checked_idx: set[int] = set()
            for target_str in (norm_clean, norm_raw):
                for i in range(0, max(0, len(target_str) - 2)):
                    idxs = self._gram3_to_keys.get(target_str[i : i + 3])
                    if not idxs:
                        continue
                    for idx in idxs:
                        if idx in checked_idx:
                            continue
                        checked_idx.add(idx)
                        k, vals = self.substring_keys[idx]
                        if k in target_str:
                            if len(k) < 6 and len(k) < len(norm_clean) * 0.65:
                                continue
                            for bid, is_prim in vals:
                                if bid in seen_bids:
                                    continue
                                ws = self.subjects[bid]
                                if self.is_negative_title(raw_title, ws):
                                    continue
                                if not self._season_compatible(cand_season, ws, k):
                                    continue
                                seen_bids.add(bid)
                                candidate_cands.append((ws, k, is_prim, len(k)))

        if not candidate_cands:
            return None

        scored: list[tuple[float, _WebSubject, str]] = []
        for ws, k, mrank, klen in candidate_cands:
            sc = klen * 3.0 + mrank * 12.0
            if cand_years and ws.item.year:
                if ws.item.year in cand_years or any(abs(y - ws.item.year) <= 1 for y in cand_years):
                    sc += 25.0
                elif all(abs(y - ws.item.year) >= 4 for y in cand_years):
                    sc -= 40.0
            if cand_is_movie:
                sc += 18.0 if ws.item.platform == "剧场版" else -15.0
            elif cand_is_ova:
                sc += 14.0 if ws.item.platform == "OVA" else -10.0
            elif ws.item.platform == "TV":
                sc += 4.0
            scored.append((sc, ws, k))

        scored.sort(key=lambda x: (-x[0], -(x[1].item.year or 0), x[1].bgm_id))
        best_sc, best_ws, best_k = scored[0]
        if best_sc < 18.0:
            return None
        if require_unambiguous and len(scored) >= 2:
            second_sc, _, _ = scored[1]
            if second_sc >= best_sc - 8.0:
                return None
        return best_ws, best_k, best_sc


def _existing_web_index(manifest_dir: Path) -> dict[tuple[str, str], dict[str, Any]]:
    """Map existing `(platform, source_key)` -> existing normalized web source dict from `manifest/shards/`."""
    existing = load_all_manifest_records(manifest_dir / "shards")
    out: dict[tuple[str, str], dict[str, Any]] = {}
    for rec in existing.values():
        for ws in rec.get("web_sources") or ():
            if isinstance(ws, dict):
                p = str(ws.get("platform") or "").strip().lower()
                k = str(ws.get("source_key") or "").strip()
                if p and k:
                    out[(p, k)] = ws
    return out


def _load_json_list(path: Path, key: str) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    raw = json.loads(path.read_text(encoding="utf-8"))
    if isinstance(raw, dict) and isinstance(raw.get(key), list):
        return [x for x in raw[key] if isinstance(x, dict)]
    if isinstance(raw, list):
        return [x for x in raw if isinstance(x, dict)]
    return []


# =============================================================================
# YouTube Incremental Sync (GitHub Actions friendly, Data API v3, zero search)
# =============================================================================

class _YouTubeV3Client:
    BASE = "https://www.googleapis.com/youtube/v3"

    def __init__(self, api_key: str, *, proxy_url: str | None = None) -> None:
        self.api_key = api_key.strip()
        if not self.api_key:
            raise RuntimeError("Missing YOUTUBE_API_KEY")
        kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(20.0, connect=8.0),
            "headers": {"User-Agent": DEFAULT_UA},
            "follow_redirects": True,
        }
        if proxy_url:
            kwargs["proxy"] = proxy_url
        self.client = httpx.Client(**kwargs)
        self.quota_units = 0

    def close(self) -> None:
        self.client.close()

    def _get(self, endpoint: str, params: dict[str, Any]) -> dict[str, Any]:
        p = {**params, "key": self.api_key}
        r = self.client.get(f"{self.BASE}/{endpoint}", params=p)
        self.quota_units += 1
        if r.status_code == 403:
            txt = r.text
            if "quotaExceeded" in txt:
                raise RuntimeError("YouTube Data API v3 daily quota exceeded")
            return {}
        if r.status_code == 404:
            return {}
        r.raise_for_status()
        return r.json()

    def channel_playlists(self, channel_id: str, *, max_pages: int = 2) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        token: str | None = None
        for _ in range(max(1, max_pages)):
            params: dict[str, Any] = {
                "part": "snippet,contentDetails",
                "channelId": channel_id,
                "maxResults": 50,
            }
            if token:
                params["pageToken"] = token
            data = self._get("playlists", params)
            items = data.get("items") or []
            out.extend(items)
            token = data.get("nextPageToken")
            if not token or not items:
                break
        return out

    def playlist_items(self, playlist_id: str, *, max_pages: int = 3) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        token: str | None = None
        for _ in range(max(1, max_pages)):
            params: dict[str, Any] = {
                "part": "contentDetails",
                "playlistId": playlist_id,
                "maxResults": 50,
            }
            if token:
                params["pageToken"] = token
            data = self._get("playlistItems", params)
            items = data.get("items") or []
            out.extend(items)
            token = data.get("nextPageToken")
            if not token or not items:
                break
        return out

    def videos_batch(self, video_ids: list[str]) -> dict[str, dict[str, Any]]:
        out: dict[str, dict[str, Any]] = {}
        uniq = list(dict.fromkeys(v for v in video_ids if v))
        for i in range(0, len(uniq), 50):
            chunk = uniq[i : i + 50]
            data = self._get(
                "videos",
                {
                    "part": "snippet,contentDetails,status",
                    "id": ",".join(chunk),
                },
            )
            for it in data.get("items") or []:
                vid = it.get("id")
                if vid:
                    out[vid] = it
        return out


def sync_youtube_incremental(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    *,
    api_key: str,
    channels_file: Path | None = None,
    proxy_url: str | None = None,
    max_channels: int = 0,
    playlist_pages: int = 2,
    recent_only_refresh: bool = True,
    force: bool = False,
    today: _dt.date | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Incremental YouTube official distributor & `bangumi-data` playlist sync."""
    mdir = Path(manifest_dir)
    ref_today = today or _dt.date.today()
    today_iso = ref_today.isoformat()
    recent_cutoff_year = ref_today.year - 1

    bd = fetch_bangumi_data(proxy_url=proxy_url)
    matcher = WebTitleCatalog(catalog, extra_aliases_by_bgm=bd.extra_aliases_by_bgm, today=ref_today)
    existing_web = _existing_web_index(mdir)

    ch_path = channels_file or (mdir / "sources" / "yt_channels.json")
    channels = _load_json_list(ch_path, "channels")
    if max_channels > 0:
        channels = channels[:max_channels]

    yt = _YouTubeV3Client(api_key, proxy_url=proxy_url)
    stats: dict[str, Any] = {
        "channels_scanned": 0,
        "playlists_seen": 0,
        "playlists_matched": 0,
        "playlists_skipped_known": 0,
        "playlists_verified": 0,
        "playlists_rejected": 0,
        "items_updated": 0,
        "quota_units": 0,
    }
    by_item: dict[str, list[dict[str, Any]]] = defaultdict(list)

    try:
        # 1. Gather candidate playlists: (bgm_id, playlist_id, channel_name, region, title, is_authoritative)
        candidates: list[tuple[int, str, str, str, str, bool]] = []
        seen_pair: set[tuple[int, str]] = set()

        # 1a. Authoritative playlists from bangumi-data
        for bid, pl_list in bd.yt_playlists_by_bgm.items():
            ws = matcher.subjects.get(bid)
            if ws is None:
                continue
            for pl in pl_list:
                pid = pl["playlist_id"]
                if (bid, pid) in seen_pair:
                    continue
                seen_pair.add((bid, pid))
                candidates.append((bid, pid, pl["site"], pl["region"], ws.item.title, True))

        # 1b. Latest playlists from curated official distributor channels
        for ch in channels:
            cid = str(ch.get("channel_id") or "").strip()
            cname = str(ch.get("name") or ch.get("handle") or cid).strip()
            region = str(ch.get("region") or "GLOBAL").strip()
            if not cid:
                continue
            stats["channels_scanned"] += 1
            pls = yt.channel_playlists(cid, max_pages=playlist_pages)
            stats["playlists_seen"] += len(pls)
            for pl in pls:
                pid = str(pl.get("id") or "").strip()
                sn = pl.get("snippet") or {}
                ptitle = str(sn.get("title") or "").strip()
                icnt = int((pl.get("contentDetails") or {}).get("itemCount") or 0)
                if not pid or icnt <= 0 or icnt > 260:
                    continue
                res = matcher.match_title(ptitle, require_unambiguous=True)
                if not res:
                    continue
                ws, _, _ = res
                if not ws.is_mv_cm and SKIP_YT_PLAYLIST_RE.search(ptitle):
                    continue
                if PROMO_ONLY_YT_CH_RE.search(cname) and ws.item.platform not in ("WEB", "其他"):
                    continue
                if (ws.bgm_id, pid) in seen_pair:
                    continue
                seen_pair.add((ws.bgm_id, pid))
                candidates.append((ws.bgm_id, pid, cname, region, ptitle, False))

        stats["playlists_matched"] = len(candidates)

        # 2. Verify only new playlists (or recent seasonal ones that may have gained episodes)
        for bid, pid, cname, region, ptitle, is_auth in candidates:
            ws = matcher.subjects[bid]
            skey = f"yt_pl:{pid}"
            prev_ws = existing_web.get(("youtube", skey))
            is_recent = (ws.item.year is not None and ws.item.year >= recent_cutoff_year)
            if prev_ws is not None and not force and (not recent_only_refresh or not is_recent):
                stats["playlists_skipped_known"] += 1
                continue

            is_members = bool(MEMBERS_ONLY_RE.search(ptitle))
            items = yt.playlist_items(pid, max_pages=3)
            vids = [
                str((it.get("contentDetails") or {}).get("videoId") or "")
                for it in items
                if (it.get("contentDetails") or {}).get("videoId")
            ]
            if not vids:
                stats["playlists_rejected"] += 1
                continue

            vmeta = yt.videos_batch(vids)
            min_ep_dur = matcher.expected_min_ep_dur(ws)
            valid_segs: list[list[Any]] = []
            valid_ep_pairs: list[tuple[str, str, list[list[int]]]] = []
            ignore_nums = _extract_title_ignore_nums((ws.item.title, ws.item.orig, *ws.item.aliases))
            region_sample = None
            audio_sample = ""
            real_ch = cname

            for vid in vids:
                vm = vmeta.get(vid) or {}
                if (vm.get("status") or {}).get("privacyStatus") != "public":
                    continue
                sn = vm.get("snippet") or {}
                cd = vm.get("contentDetails") or {}
                vt = str(sn.get("title") or "")
                dur = parse_iso8601_duration(cd.get("duration")) or 0
                if dur < 25:
                    continue
                if not ws.is_mv_cm and NON_EP_ITEM_RE.search(vt):
                    continue
                if dur < min_ep_dur:
                    continue
                if sn.get("channelTitle"):
                    real_ch = str(sn["channelTitle"])
                if region_sample is None and isinstance(cd.get("regionRestriction"), dict):
                    region_sample = cd["regionRestriction"]
                if not audio_sample:
                    audio_sample = str(sn.get("defaultAudioLanguage") or sn.get("defaultLanguage") or "").lower()
                w_url = f"https://www.youtube.com/watch?v={vid}"
                valid_segs.append([w_url, [[0, dur]]])
                ek = extract_episode_key(
                    vt,
                    is_movie_or_single=(ws.item.platform == "剧场版"),
                    title_ignore_nums=ignore_nums,
                )
                if ek and VALID_EP_KEY_RE.match(ek):
                    valid_ep_pairs.append((ek, w_url, [[0, dur]]))

            dt_item = parse_iso_date(ws.item.date)
            is_airing_recent = bool(dt_item and (ref_today - dt_item).days <= 180)
            min_needed = 1 if (is_auth or ws.item.platform != "TV" or is_airing_recent) else 2
            ratio_ok = (len(valid_segs) / max(1, len(vids))) >= 0.40 or is_auth

            if len(valid_segs) >= min_needed and ratio_ok:
                has_geo = bool(region_sample and (region_sample.get("allowed") or region_sample.get("blocked")))
                access_tier = "members_only" if is_members else ("free_geo_restricted" if has_geo else "free_public")
                # Minimal-diff check: skip re-emitting unchanged existing playlists
                if prev_ws is not None and not force:
                    prev_eps = (prev_ws.get("eps") or [0, 0])[0]
                    if len(valid_segs) <= int(prev_eps or 0) and str(prev_ws.get("access_tier") or "") == access_tier:
                        stats["playlists_skipped_known"] += 1
                        continue
                url = f"https://www.youtube.com/playlist?list={pid}"
                score = 142.0 if access_tier == "free_public" else (130.0 if access_tier == "free_geo_restricted" else 95.0)
                if region in ("TW", "HK/MO", "TW/HK"):
                    score += 8.0
                entry: dict[str, Any] = {
                    "source_key": skey,
                    "platform": "youtube",
                    "kind": "yt_playlist",
                    "source_tier": "YT_OFFICIAL",
                    "access_tier": access_tier,
                    "stage": "hot_yt_official",
                    "url": url,
                    "segments": valid_segs,
                    "title": ptitle,
                    "channel": real_ch,
                    "eps": [len(valid_segs), len(valid_segs)],
                    "height": 1080,
                    "ttl": "long_term",
                    "score": round(score, 2),
                    "first_seen": today_iso,
                    "last_seen": today_iso,
                }
                if audio_sample:
                    entry["audio_lang"] = audio_sample
                if region_sample:
                    entry["region"] = region_sample
                if valid_ep_pairs:
                    ep_map: dict[str, dict[str, Any]] = {}
                    for ek, w_url, rngs in valid_ep_pairs:
                        if ek not in ep_map:
                            ep_map[ek] = {"url": w_url, "ranges": rngs, "access_tier": access_tier}
                    if ep_map:
                        entry["ep_map"] = ep_map
                by_item[ws.item.id].append(entry)
                stats["playlists_verified"] += 1
            else:
                stats["playlists_rejected"] += 1
    finally:
        stats["quota_units"] = yt.quota_units
        stats["items_updated"] = len(by_item)
        yt.close()

    return dict(by_item), stats


# =============================================================================
# Bilibili Incremental Sync (Domestic direct IP ONLY: trust_env=False)
# =============================================================================

class _BiliDirectClient:
    """Direct domestic IP (`trust_env=False`), WBI-signed Bilibili client with strict 4xx breaker."""

    def __init__(self, cred_path: Path | None = None) -> None:
        self.cred_path = cred_path or (Path.home() / ".bilibili-cli" / "credential.json")
        self.has_cred = False
        self.is_login = False
        cookies: dict[str, str] = {}
        if self.cred_path.is_file():
            try:
                cred = json.loads(self.cred_path.read_text(encoding="utf-8"))
                if cred.get("sessdata"):
                    self.has_cred = True
                    cookies = {
                        "SESSDATA": str(cred["sessdata"]),
                        "bili_jct": str(cred.get("bili_jct") or ""),
                        "buvid3": str(cred.get("buvid3") or ""),
                        "buvid4": str(cred.get("buvid4") or ""),
                        "DedeUserID": str(cred.get("dedeuserid") or ""),
                    }
            except Exception:
                self.has_cred = False

        headers = {
            "User-Agent": DEFAULT_UA,
            "Referer": "https://www.bilibili.com/",
            "Origin": "https://www.bilibili.com",
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "zh-CN,zh;q=0.9",
            "Sec-Ch-Ua": '"Chromium";v="136", "Google Chrome";v="136", "Not.A/Brand";v="99"',
            "Sec-Ch-Ua-Mobile": "?0",
            "Sec-Ch-Ua-Platform": '"Windows"',
            "Sec-Fetch-Site": "same-site",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Dest": "empty",
        }
        self.client = httpx.Client(
            headers=headers,
            cookies=cookies,
            trust_env=False,  # CRITICAL: always domestic direct routing, never proxy SESSDATA!
            timeout=httpx.Timeout(18.0, connect=8.0),
            follow_redirects=True,
        )
        self._last_ts: dict[str, float] = {}
        self._wbi_keys: tuple[str, str] | None = None
        self.http_calls = 0
        self.breaker_tripped = False
        self.breaker_reason = ""

    def close(self) -> None:
        self.client.close()

    def _pace(self, bucket: str, interval: float, jitter: float = 0.0) -> None:
        now = time.monotonic()
        last = self._last_ts.get(bucket, 0.0)
        wait = interval + (random.uniform(0.0, jitter) if jitter > 0 else 0.0) - (now - last)
        if wait > 0:
            time.sleep(wait)
        self._last_ts[bucket] = time.monotonic()

    def init_nav(self) -> bool:
        """Fetch WBI keys and verify whether `SESSDATA` login is active."""
        self._pace("nav", 0.3)
        r = self.client.get("https://api.bilibili.com/x/web-interface/nav")
        self.http_calls += 1
        if 400 <= r.status_code < 500:
            self.breaker_tripped = True
            self.breaker_reason = f"nav HTTP {r.status_code}"
            return False
        j = r.json()
        data = j.get("data") or {}
        self.is_login = bool(data.get("isLogin"))
        wbi = data.get("wbi_img") or {}
        img_u = str(wbi.get("img_url") or "")
        sub_u = str(wbi.get("sub_url") or "")
        if img_u and sub_u:
            img_key = img_u.rsplit("/", 1)[-1].split(".")[0]
            sub_key = sub_u.rsplit("/", 1)[-1].split(".")[0]
            self._wbi_keys = (img_key, sub_key)
        return self.is_login

    def _sign_wbi(self, params: dict[str, Any]) -> dict[str, str]:
        if self._wbi_keys is None:
            self.init_nav()
        if self._wbi_keys is None:
            raise RuntimeError("Failed to obtain Bilibili WBI keys")
        img_key, sub_key = self._wbi_keys
        orig = img_key + sub_key
        mixin = "".join(orig[i] for i in MIXIN_KEY_ENC_TAB)[:32]
        p = {k: "".join(c for c in str(v) if c not in "!'()*") for k, v in params.items()}
        p["wts"] = str(int(time.time()))
        p = dict(sorted(p.items()))
        qs = urllib.parse.urlencode(p)
        p["w_rid"] = hashlib.md5((qs + mixin).encode()).hexdigest()
        return p

    def pgc_index_page(
        self,
        *,
        season_type: int,
        area: int,
        page: int,
        pagesize: int = 30,
        season_status: int = -1,
        style_id: int = -1,
        pace_interval: float = 0.45,
    ) -> dict[str, Any]:
        self._pace("pgc", pace_interval, 0.15)
        params: dict[str, Any] = {
            "season_type": season_type,
            "area": area,
            "page": page,
            "pagesize": pagesize,
            "season_status": season_status,
            "type": 1,
            "order": 0,  # newest updated first
        }
        if style_id != -1:
            params["style_id"] = style_id
        r = self.client.get("https://api.bilibili.com/pgc/season/index/result", params=params)
        self.http_calls += 1
        if 400 <= r.status_code < 500:
            self.breaker_tripped = True
            self.breaker_reason = f"pgc_index HTTP {r.status_code}"
            return {}
        j = r.json()
        if j.get("code") != 0:
            return {}
        return j.get("data") or {}

    def space_videos_page(self, mid: int, *, page: int = 1, ps: int = 30) -> list[dict[str, Any]]:
        if self.breaker_tripped:
            return []
        self._pace("space", 0.45, 0.25)
        signed = self._sign_wbi({"mid": mid, "ps": ps, "pn": page, "order": "pubdate"})
        r = self.client.get(
            "https://api.bilibili.com/x/space/wbi/arc/search",
            params=signed,
            headers={"Referer": f"https://space.bilibili.com/{mid}/video"},
        )
        self.http_calls += 1
        if 400 <= r.status_code < 500:
            self.breaker_tripped = True
            self.breaker_reason = f"space_arc HTTP {r.status_code} (mid={mid})"
            return []
        j = r.json()
        code = j.get("code")
        if code in (-412, -352, -799):
            self.breaker_tripped = True
            self.breaker_reason = f"space_arc code={code} ({j.get('message', '')})"
            return []
        if code != 0:
            return []
        return list((((j.get("data") or {}).get("list") or {}).get("vlist")) or [])

    def pgc_season_info(self, season_id: int) -> dict[str, Any]:
        """Fetch per-episode Bilibili PGC season info (`ep_id`, `title`, `status`, `badge`, `duration`)."""
        if self.breaker_tripped:
            return {}
        self._pace("pgc_ep", 0.45, 0.15)
        r = self.client.get(
            "https://api.bilibili.com/pgc/view/web/season",
            params={"season_id": season_id},
        )
        self.http_calls += 1
        if 400 <= r.status_code < 500:
            self.breaker_tripped = True
            self.breaker_reason = f"pgc_season HTTP {r.status_code} (ss{season_id})"
            return {}
        j = r.json()
        if j.get("code") != 0:
            return {}
        return j.get("result") or {}

    def video_view(self, bvid: str) -> dict[str, Any]:
        if self.breaker_tripped:
            return {}
        self._pace("view", 0.35, 0.15)
        r = self.client.get("https://api.bilibili.com/x/web-interface/view", params={"bvid": bvid})
        self.http_calls += 1
        if 400 <= r.status_code < 500:
            self.breaker_tripped = True
            self.breaker_reason = f"view HTTP {r.status_code} ({bvid})"
            return {}
        j = r.json()
        if j.get("code") != 0:
            return {}
        return j.get("data") or {}

    def danmaku_xml(self, cid: int) -> bytes:
        self._pace("dm", 0.15, 0.05)
        try:
            r = self.client.get(f"https://comment.bilibili.com/{cid}.xml")
            self.http_calls += 1
            return r.content if r.status_code == 200 else b""
        except Exception:
            return b""


def load_sync_state(path: Path | None) -> dict[str, Any]:
    """Load persisted sync watermarks & health state (returns empty default if missing/corrupt)."""
    if path is None or not path.is_file():
        return {"version": 1, "up_watermarks": {}}
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            raw.setdefault("version", 1)
            if not isinstance(raw.get("up_watermarks"), dict):
                raw["up_watermarks"] = {}
            return raw
    except Exception:
        pass
    return {"version": 1, "up_watermarks": {}}


def save_sync_state(path: Path | None, state: dict[str, Any]) -> None:
    """Atomically write sync state JSON so sudden power loss never corrupts watermarks."""
    if path is None:
        return
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".state_", suffix=".tmp", dir=str(p.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        tmp_path.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        os.replace(tmp_path, p)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def compute_adaptive_pgc_pages(base_pages: int, last_ok_ts: int | None, now_ts: int) -> int:
    """Scale Bilibili PGC index page window automatically after multi-day outages."""
    if base_pages <= 0:
        return 0
    if not last_ok_ts or last_ok_ts <= 0:
        return base_pages
    gap_days = max(0.0, (now_ts - int(last_ok_ts)) / 86400.0)
    if gap_days <= 3.0:
        return base_pages
    return min(60, base_pages + int(gap_days * 1.5))


def sync_bilibili_incremental(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    *,
    cred_path: Path | None = None,
    ups_file: Path | None = None,
    state_file: Path | None = None,
    tiers: tuple[str, ...] = ("T1_OFFICIAL", "T2_CLEAN_ARCHIVE", "T3_STRUCTURED_REUPLOAD"),
    pgc_pages: int = 12,
    max_ups: int = 0,
    up_pages: int = 1,
    max_catchup_pages: int = 6,
    proxy_for_bangumi_data: str | None = None,
    today: _dt.date | None = None,
    now_ts: int | None = None,
    bili_client: Any | None = None,
    bangumi_data: BangumiDataIndex | None = None,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, Any]]:
    """Direct domestic-IP incremental Bilibili PGC + self-healing watermark UP space sync."""
    mdir = Path(manifest_dir)
    ref_today = today or _dt.date.today()
    today_iso = ref_today.isoformat()
    ref_now_ts = int(now_ts if now_ts is not None else time.time())

    state = load_sync_state(state_file)
    up_watermarks: dict[str, int] = {
        str(k): int(v) for k, v in (state.get("up_watermarks") or {}).items() if str(v).isdigit()
    }

    bd = bangumi_data if bangumi_data is not None else fetch_bangumi_data(
        proxy_url=proxy_for_bangumi_data,
        trust_env=bool(proxy_for_bangumi_data),
    )
    matcher = WebTitleCatalog(catalog, extra_aliases_by_bgm=bd.extra_aliases_by_bgm, today=ref_today)
    existing_web = _existing_web_index(mdir)

    bili = bili_client if bili_client is not None else _BiliDirectClient(cred_path=cred_path)
    owns_client = bili_client is None

    eff_pgc_pages = compute_adaptive_pgc_pages(pgc_pages, state.get("bili_pgc_last_ok_ts"), ref_now_ts)
    pgc_pace = 0.60 if (pgc_pages > 0 and eff_pgc_pages > pgc_pages) else 0.45

    stats: dict[str, Any] = {
        "is_login": False,
        "pgc_pages_used": eff_pgc_pages,
        "pgc_completed": False,
        "pgc_scanned": 0,
        "pgc_matched": 0,
        "ups_total": 0,
        "ups_scanned": 0,
        "ups_completed": 0,
        "up_videos_seen": 0,
        "up_videos_skipped_known": 0,
        "up_videos_verified": 0,
        "up_videos_rejected_dm": 0,
        "catchup_extra_pages": 0,
        "up_watermarks_updated": 0,
        "items_updated": 0,
        "http_calls": 0,
        "breaker_tripped": False,
        "breaker_reason": "",
    }
    by_item: dict[str, list[dict[str, Any]]] = defaultdict(list)

    try:
        is_login = bili.init_nav()
        stats["is_login"] = is_login

        # -----------------------------------------------------------------
        # Part A: Official Bilibili JP PGC Index (adaptive outage catch-up)
        # -----------------------------------------------------------------
        specs = [(1, -1), (2, 10059)]
        free_ss: set[int] = set()
        page_cap = eff_pgc_pages if eff_pgc_pages > 0 else 180

        for stype, sty in specs:
            if bili.breaker_tripped:
                break
            for page in range(1, page_cap + 1):
                d = bili.pgc_index_page(
                    season_type=stype,
                    area=2,
                    page=page,
                    pagesize=30,
                    season_status=1,
                    style_id=sty,
                    pace_interval=pgc_pace,
                )
                lst = d.get("list") or []
                for it in lst:
                    if it.get("season_id"):
                        free_ss.add(int(it["season_id"]))
                if not d.get("has_next") or not lst or bili.breaker_tripped:
                    break

        seen_ss: set[int] = set()
        for stype, sty in specs:
            if bili.breaker_tripped:
                break
            for page in range(1, page_cap + 1):
                d = bili.pgc_index_page(
                    season_type=stype,
                    area=2,
                    page=page,
                    pagesize=30,
                    season_status=-1,
                    style_id=sty,
                    pace_interval=pgc_pace,
                )
                lst = d.get("list") or []
                for it in lst:
                    ss = int(it.get("season_id") or 0)
                    if not ss or ss in seen_ss:
                        continue
                    seen_ss.add(ss)
                    stats["pgc_scanned"] += 1

                    title = str(it.get("title") or "").strip()
                    md = str(it.get("media_id") or "").strip()
                    badge = str(it.get("badge") or "").strip()
                    index_show = str(it.get("index_show") or "").strip()
                    if any(bad in index_show for bad in ("即将开播", "预告", "PV")) and "全" not in index_show:
                        continue

                    ep_hint = 1 if stype == 2 else 0
                    m_full = re.search(r"全(\d+)[话集]", index_show)
                    m_upd = re.search(r"第(\d+)[话集]", index_show)
                    if m_full:
                        ep_hint = int(m_full.group(1))
                    elif m_upd:
                        ep_hint = int(m_upd.group(1))

                    ws: _WebSubject | None = None
                    bid = bd.bili_cn_md_to_bgm.get(md)
                    if bid is not None:
                        ws = matcher.subjects.get(bid)
                    else:
                        res = matcher.match_title(title, require_unambiguous=True)
                        if res:
                            cand_ws, mkey, _ = res
                            if stype == 2 and cand_ws.item.platform not in ("剧场版", "OVA", "其他"):
                                ws = None
                            elif stype == 2 and len(mkey) < 4 and norm_title(title) != mkey:
                                ws = None
                            else:
                                ws = cand_ws
                    if ws is None:
                        continue

                    is_free = (ss in free_ss) and ("大会员" not in badge) and ("付费" not in badge) and ("会员专享" not in badge)
                    access_tier = "free_public" if is_free else "vip_pgc"
                    pgc_key = f"bili_pgc:ss{ss}"
                    prev_pgc = existing_web.get(("bilibili", pgc_key))
                    if prev_pgc is not None:
                        prev_eps = int((prev_pgc.get("eps") or [0, 0])[0] or 0)
                        if (ep_hint or 1) <= prev_eps and str(prev_pgc.get("access_tier") or "") == access_tier:
                            continue
                    url = f"https://www.bilibili.com/bangumi/play/ss{ss}"
                    pgc_entry: dict[str, Any] = {
                        "source_key": pgc_key,
                        "platform": "bilibili",
                        "kind": "bili_pgc",
                        "source_tier": "PGC",
                        "access_tier": access_tier,
                        "stage": "hot_bili_pgc",
                        "url": url,
                        "segments": [[url, [[0, 0]]]],
                        "title": title,
                        "channel": "bilibili官方番剧",
                        "eps": [ep_hint or 1, ep_hint or 1],
                        "height": 1080,
                        "audio_lang": "ja",
                        "region": {"allowed": ["CN"]},
                        "ttl": "long_term",
                        "score": 160.0 if is_free else 125.0,
                        "first_seen": today_iso,
                        "last_seen": today_iso,
                    }
                    # Populate explicit per-episode `ep_map` on newly discovered/updated PGC seasons
                    if not bili.breaker_tripped:
                        from .episode_resolver import parse_bili_pgc_season_ep_map

                        s_res = bili.pgc_season_info(ss)
                        if s_res and not bili.breaker_tripped:
                            ign = _extract_title_ignore_nums((ws.item.title, ws.item.orig, *ws.item.aliases))
                            em = parse_bili_pgc_season_ep_map(s_res, is_hktw=False, title_ignore_nums=ign)
                            if em:
                                pgc_entry["ep_map"] = em
                    by_item[ws.item.id].append(pgc_entry)
                    stats["pgc_matched"] += 1
                if not d.get("has_next") or not lst or bili.breaker_tripped:
                    break

        if not bili.breaker_tripped:
            stats["pgc_completed"] = True
            state["bili_pgc_last_ok_ts"] = ref_now_ts

        # -----------------------------------------------------------------
        # Part B: Curated T1-T3 UP Spaces (per-UP watermark catch-up + starvation-free order)
        # -----------------------------------------------------------------
        if is_login and not bili.breaker_tripped:
            up_path = ups_file or (mdir / "sources" / "bili_ups.json")
            want_tiers = set(tiers)
            ups = [u for u in _load_json_list(up_path, "ups") if str(u.get("tier") or "") in want_tiers]
            # Starvation-free ordering: oldest / never-synced / interrupted UPs ALWAYS run first!
            ups.sort(key=lambda u: (up_watermarks.get(str(int(u.get("mid") or 0)), 0), int(u.get("mid") or 0)))
            if max_ups > 0:
                ups = ups[:max_ups]
            stats["ups_total"] = len(ups)

            tier_short = {
                "T1_OFFICIAL": "T1",
                "T2_CLEAN_ARCHIVE": "T2",
                "T3_STRUCTURED_REUPLOAD": "T3",
                "T4_ENCRYPTED_ANIME": "T4",
            }
            for idx_up, up in enumerate(ups, 1):
                if bili.breaker_tripped:
                    break
                mid = int(up.get("mid") or 0)
                up_name = str(up.get("name") or f"mid:{mid}")
                up_tier = str(up.get("tier") or "T3_STRUCTURED_REUPLOAD")
                if not mid:
                    continue
                stats["ups_scanned"] += 1

                mid_key = str(mid)
                prev_wm = up_watermarks.get(mid_key)
                # When a watermark exists, allow adaptive pagination up to max_catchup_pages
                # until we cross `created <= prev_wm` (auto-recovers multi-week outages / expired cookies!).
                page_limit = max(up_pages, max_catchup_pages) if prev_wm is not None else max(1, up_pages)
                max_created_seen = prev_wm or 0
                reached_watermark = False
                up_completed = True

                for pg in range(1, page_limit + 1):
                    vlist = bili.space_videos_page(mid, page=pg, ps=30)
                    if bili.breaker_tripped:
                        up_completed = False
                        break
                    if not vlist:
                        break
                    if pg > 1:
                        stats["catchup_extra_pages"] += 1

                    for v in vlist:
                        v_created = int(v.get("created") or 0)
                        if v_created > max_created_seen:
                            max_created_seen = v_created
                        if prev_wm is not None and v_created > 0 and v_created <= prev_wm:
                            reached_watermark = True
                            break

                        stats["up_videos_seen"] += 1
                        bvid = str(v.get("bvid") or "").strip()
                        vtitle = str(v.get("title") or "").strip()
                        vdur = parse_bili_length_sec(v.get("length"))
                        if not bvid or not vtitle or vdur < 180:
                            continue
                        skey = f"bili_ugc:{bvid}"
                        if ("bilibili", skey) in existing_web:
                            stats["up_videos_skipped_known"] += 1
                            continue
                        res = matcher.match_title(vtitle, require_unambiguous=True)
                        if not res:
                            continue
                        ws, _, _ = res
                        min_dur = matcher.expected_min_ep_dur(ws)
                        if vdur < min_dur:
                            continue

                        vinfo = bili.video_view(bvid)
                        if bili.breaker_tripped:
                            up_completed = False
                            break
                        if not vinfo:
                            continue
                        pages = vinfo.get("pages") or []
                        valid_segs: list[list[Any]] = []
                        ugc_ep_map: dict[str, dict[str, Any]] = {}
                        ign_u = _extract_title_ignore_nums((ws.item.title, ws.item.orig, *ws.item.aliases))
                        first_cid = 0
                        for pg_obj in pages:
                            pnum = int(pg_obj.get("page") or 0)
                            pdur = int(pg_obj.get("duration") or 0)
                            ppart = str(pg_obj.get("part") or "").strip()
                            if pnum <= 0 or pdur < min_dur:
                                continue
                            if len(pages) > 1 and DECOY_SP_PART_RE.search(ppart):
                                continue
                            if not first_cid and pg_obj.get("cid"):
                                first_cid = int(pg_obj["cid"])
                            p_url = f"https://www.bilibili.com/video/{bvid}" + (f"?p={pnum}" if len(pages) > 1 else "")
                            valid_segs.append([p_url, [[0, pdur]]])
                            ek = extract_episode_key(
                                ppart if len(pages) > 1 else vtitle,
                                is_movie_or_single=(len(pages) == 1 and ws.item.platform == "剧场版"),
                                title_ignore_nums=ign_u,
                            )
                            if ek and VALID_EP_KEY_RE.match(ek) and ek not in ugc_ep_map:
                                ugc_ep_map[ek] = {"url": p_url, "ranges": [[0, pdur]], "access_tier": "free_public"}

                        if not valid_segs:
                            continue
                        total_valid_dur = sum(seg[1][0][1] for seg in valid_segs)
                        if ws.item.platform == "TV" and not ws.is_short_ep and len(valid_segs) < 2 and total_valid_dur < 3600:
                            continue

                        if first_cid:
                            dm_ok, _ = audit_danmaku_xml(bili.danmaku_xml(first_cid))
                            if not dm_ok:
                                stats["up_videos_rejected_dm"] += 1
                                continue

                        kind = "bili_ugc_multip" if len(valid_segs) >= 2 else "bili_ugc_single"
                        t_code = tier_short.get(up_tier, "T3")
                        score = 138.0 if t_code == "T1" else (128.0 if t_code == "T2" else 118.0)
                        ugc_entry: dict[str, Any] = {
                            "source_key": skey,
                            "platform": "bilibili",
                            "kind": kind,
                            "source_tier": t_code,
                            "access_tier": "free_public",
                            "stage": "hot_bili_up",
                            "url": f"https://www.bilibili.com/video/{bvid}",
                            "segments": valid_segs,
                            "title": vtitle,
                            "channel": str((vinfo.get("owner") or {}).get("name") or up_name),
                            "eps": [len(valid_segs), len(valid_segs)],
                            "height": 1080,
                            "ttl": "mid_term" if t_code == "T3" else "long_term",
                            "score": score,
                            "first_seen": today_iso,
                            "last_seen": today_iso,
                        }
                        if ugc_ep_map:
                            ugc_entry["ep_map"] = ugc_ep_map
                        by_item[ws.item.id].append(ugc_entry)
                        existing_web[("bilibili", skey)] = {"eps": [len(valid_segs), len(valid_segs)], "access_tier": "free_public"}
                        stats["up_videos_verified"] += 1

                    if not up_completed or reached_watermark or len(vlist) < 30:
                        break

                if up_completed:
                    stats["ups_completed"] += 1
                    new_wm = max_created_seen if max_created_seen > 0 else ref_now_ts
                    if up_watermarks.get(mid_key) != new_wm:
                        up_watermarks[mid_key] = new_wm
                        stats["up_watermarks_updated"] += 1
                    # Checkpoint state every 10 UPs to survive sudden power loss cleanly
                    if state_file is not None and (idx_up % 10 == 0):
                        state["up_watermarks"] = up_watermarks
                        save_sync_state(state_file, state)

            if not bili.breaker_tripped and stats["ups_completed"] == stats["ups_total"]:
                state["bili_up_last_ok_ts"] = ref_now_ts
    finally:
        stats["http_calls"] = bili.http_calls
        stats["breaker_tripped"] = bili.breaker_tripped
        stats["breaker_reason"] = bili.breaker_reason
        stats["items_updated"] = len(by_item)
        state["up_watermarks"] = up_watermarks
        save_sync_state(state_file, state)
        if owns_client:
            bili.close()

    return dict(by_item), stats
