"""Authoritative Bangumi episode catalog (`manifest/catalog_episodes.jsonl.gz`), precision anime
episode-key extractor (`"1"`, `"13"`, `"12.5"`, `"sp:1"`), and BitTorrent `.torrent` video-file
to episode mapper (`[[ep_key, file_index, path_in_bt, size_bytes], ...]`).

Zero external dependencies beyond Python stdlib.
"""

from __future__ import annotations

import gzip
import json
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .bencode import TorrentCheck, _is_extra_video
from .catalog import CatalogItem, parse_bgm_id
from .rules import extract_season_num, fold_cjk, is_promo_video_path

# Valid canonical episode keys:
#   - Main episodes: "1", "12", "12.5", "105"
#   - Specials/OVAs: "sp:1", "sp:0", "sp:12.5"
#   - Multi-episode combined file span: "1-2", "1-4" (when a single video file holds multiple episodes)
VALID_EP_KEY_RE = re.compile(
    r"^(?:(?:sp:)?\d{1,4}(?:\.\d)?|\d{1,4}-\d{1,4})$"
)

_NON_EP_TITLE_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:NCOP\d*|NCED\d*|Clean[_\s-]?(?:OP|ED)\d*|PV\d*|CM\d*|Menu\d*"
    r"|TV[_\s-]?Spot\d*|Web[_\s-]?Preview\d*|Creditless|Preview|Trailer|Teaser|Promo"
    r"|Opening|Ending|Soundtrack|OST|BGM|Interview|Digest|Highlight|Shorts?)(?![A-Za-z0-9])"
    r"|予告|特報|预告|預告|先导|片头|片尾|片頭|無字幕|无字幕|映像特典|菜单|菜單|番宣|宣传片|宣傳片|抢先看|搶先看)",
    re.I,
)

# Multi-episode span marker inside a single file/video (e.g. "01-04", "第1-2话", "Ep 01~03")
_MULTI_EP_SPAN_RE = re.compile(
    r"(?:(?:第|ep\.?\s*|episode\s*|#|[\[\(【\s\-_])0*(\d{1,3})\s*[-~～到至]\s*0*(\d{1,3})(?:\s*[话集話]|[\]\)】\s\._]|$))",
    re.I,
)

# Special / OVA / OAD markers
_SP_EXPLICIT_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:SP|Special|OVA|OAD|EX|Extra)\s*[-_#.]?\s*0*(\d{1,3}(?:\.5)?)(?![A-Za-z0-9])"
    r"|(?:特别篇|特別篇|番外篇?|特典|总集篇|總集篇)\s*[-_#.]?\s*0*(\d{1,3}(?:\.5)?))",
    re.I,
)
_SP_BARE_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:SP|Special|OVA|OAD)(?![A-Za-z0-9])|特别篇|特別篇|番外篇?|总集篇|總集篇)",
    re.I,
)

# S01E13 / S2E04 / S01E12.5
_SXXEXX_RE = re.compile(r"(?<![A-Za-z0-9])S0*(\d{1,2})\s*[-_.]?\s*E0*(\d{1,4}(?:\.5)?)(?:v\d)?(?![A-Za-z0-9])", re.I)

# Explicit CJK episode: 第01话 / 第13集 / 第12.5話 / 第01回 / 第1幕 / 第01夜
_CJK_EP_RE = re.compile(r"第\s*0*(\d{1,4}(?:\.5)?)\s*[话話集回幕夜节節章弾弹]", re.I)

# Explicit Latin episode: EP01 / Ep.13 / Episode 05 / #13 / Vol.01 (careful with Vol for discs -> exclude Vol)
_LATIN_EP_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:Ep(?:isode)?\.?\s*|#)\s*0*(\d{1,4}(?:\.5)?)(?:v\d)?(?![A-Za-z0-9]))",
    re.I,
)

# Fansub bracketed or dashed slot: [01], [13v2], 【01】, " - 13 ", " - 01v2 ["
_BRACKET_EP_RE = re.compile(r"[\[\(【]\s*0*(\d{1,4}(?:\.5)?)(?:v\d)?\s*[\]\)】]", re.I)
_DASH_EP_RE = re.compile(r"(?:^|[\s_\.\-])[-－—–]\s*0*(\d{1,4}(?:\.5)?)(?:v\d)?(?=$|[\s_\.\-\[\(【])", re.I)
_TRAIL_NUM_RE = re.compile(r"(?:^|[\s_])0*(\d{1,4}(?:\.5)?)(?:v\d)?(?=$|[\s_\[\(【])", re.I)
_BARE_NUM_RE = re.compile(r"^\s*0*(\d{1,4}(?:\.5)?)(?:v\d)?\s*$", re.I)

# Technical / release noise stripped BEFORE fallback numeric-slot parsing
_TECH_STRIP_RE = re.compile(
    r"(?:\[[0-9A-Fa-f]{8}\]|\([0-9A-Fa-f]{8}\)"  # CRC32
    r"|\b(?:2160|1440|1080|720|576|480|360)[pi]\b"
    r"|\b(?:1920x1080|1280x720|3840x2160|2560x1440)\b"
    r"|\b(?:x264|x265|h\.?264|h\.?265|hevc|avc|av1|vp9|mpeg[24]|divx|xvid)\b"
    r"|\b(?:10bit|8bit|10-bit|8-bit|hi10p?|ma10p|yuv420p10|hdr10\+?|dolby|dv)\b"
    r"|\b(?:aac|flac|ac3|eac3|ddp|dts|opus|mp3|vorbis|truehd|pcm|lpcm|2\.0|5\.1|7\.1)\b"
    r"|\b(?:bdrip|webrip|web-dl|dvdrip|hdtv|bdremux|remux|bdr|raws?|v2|v3|v4|fin|end|final)\b"
    r"|\b(?:60fps|30fps|24fps|23\.976fps)\b"
    r"|\b(?:19[5-9]\d|20[0-3]\d)\b"  # calendar years
    r"|\bS0?\d{1,2}\b"               # bare season marker (after SxxExx already checked!)
    r"|第[1-9一二三四五六七八九十]+[季期部])",
    re.I,
)

_LEADING_GROUP_RE = re.compile(r"^(?:\s*[\[\(【][^\]\)】]{1,40}[\]\)】]\s*)+")
_DUR_HMS_RE = re.compile(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$")
_DUR_MIN_RE = re.compile(r"(?:(\d+)\s*[h时時])?\s*(\d+)\s*(?:m(?:in)?|分)", re.I)


def format_ep_sort(sort_val: float | int | str) -> str:
    """Format Bangumi episode sort number cleanly: `1.0 -> '1'`, `12.5 -> '12.5'`."""
    try:
        f = float(sort_val)
    except Exception:
        s = str(sort_val or "").strip()
        return s or "1"
    if f == int(f):
        return str(int(f))
    return f"{f:.1f}".rstrip("0").rstrip(".")


def make_ep_key(ep_type: int, sort_val: float | int | str) -> str:
    num = format_ep_sort(sort_val)
    return f"sp:{num}" if int(ep_type) == 1 else num


def ep_key_sort_tuple(ep_key: str) -> tuple[int, float, str]:
    """Deterministic sort key: main episodes first in numeric order, then spans, then SPs."""
    s = str(ep_key or "").strip()
    if s.startswith("sp:"):
        try:
            return (2, float(s[3:]), s)
        except ValueError:
            return (2, 9999.0, s)
    if "-" in s:
        left = s.split("-", 1)[0]
        try:
            return (1, float(left), s)
        except ValueError:
            return (1, 9999.0, s)
    try:
        return (0, float(s), s)
    except ValueError:
        return (3, 9999.0, s)


def parse_bgm_duration_sec(raw: Any) -> int | None:
    if isinstance(raw, (int, float)) and raw > 0:
        return int(raw)
    s = str(raw or "").strip()
    if not s:
        return None
    m = _DUR_HMS_RE.match(s)
    if m:
        a, b, c = int(m.group(1)), int(m.group(2)), m.group(3)
        if c is not None:
            return a * 3600 + b * 60 + int(c)
        return a * 60 + b
    m2 = _DUR_MIN_RE.search(s)
    if m2:
        h = int(m2.group(1) or 0)
        mi = int(m2.group(2) or 0)
        return h * 3600 + mi * 60
    return None


@dataclass(frozen=True, slots=True)
class EpisodeEntry:
    ep_id: int
    key: str
    ep_type: int          # 0=main, 1=sp
    sort: float
    title: str = ""
    orig_title: str = ""
    airdate: str = ""
    duration_sec: int | None = None

    def to_compact_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "ep_id": self.ep_id,
            "key": self.key,
            "type": self.ep_type,
            "sort": int(self.sort) if self.sort == int(self.sort) else round(self.sort, 1),
        }
        if self.title:
            d["title"] = self.title
        if self.orig_title and self.orig_title != self.title:
            d["orig"] = self.orig_title
        if self.airdate:
            d["date"] = self.airdate
        if self.duration_sec:
            d["dur"] = self.duration_sec
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> EpisodeEntry:
        ep_type = int(d.get("type") or 0)
        sort_v = float(d.get("sort") or 0)
        key = str(d.get("key") or make_ep_key(ep_type, sort_v)).strip()
        title = str(d.get("title") or "").strip()
        orig = str(d.get("orig") or title).strip()
        dur_raw = d.get("dur")
        dur = int(dur_raw) if isinstance(dur_raw, int) and dur_raw > 0 else None
        return cls(
            ep_id=int(d.get("ep_id") or 0),
            key=key,
            ep_type=ep_type,
            sort=sort_v,
            title=title,
            orig_title=orig,
            airdate=str(d.get("date") or "").strip()[:10],
            duration_sec=dur,
        )


def parse_bangumi_episodes_zip(
    archive_path: Path,
    allowed_bgm_ids: set[int] | None = None,
) -> dict[str, list[EpisodeEntry]]:
    """Parse playable episodes (`type in (0, 1)`) from `bangumi/Archive` zip `episode.jsonlines`."""
    by_item: dict[str, list[EpisodeEntry]] = {}
    with zipfile.ZipFile(archive_path) as zf:
        if "episode.jsonlines" not in zf.namelist():
            return by_item
        with zf.open("episode.jsonlines") as fh:
            for line in fh:
                obj = json.loads(line)
                ep_type = int(obj.get("type") if obj.get("type") is not None else -1)
                if ep_type not in (0, 1):
                    continue
                sid = int(obj.get("subject_id") or 0)
                if not sid:
                    continue
                if allowed_bgm_ids is not None and sid not in allowed_bgm_ids:
                    continue
                sort_raw = obj.get("sort")
                if sort_raw is None:
                    continue
                try:
                    sort_v = float(sort_raw)
                except (TypeError, ValueError):
                    continue
                if sort_v < 0:
                    continue
                ep_id = int(obj.get("id") or 0)
                key = make_ep_key(ep_type, sort_v)
                name_cn = re.sub(r"\s+", " ", str(obj.get("name_cn") or "")).strip()
                name_orig = re.sub(r"\s+", " ", str(obj.get("name") or "")).strip()
                airdate = str(obj.get("airdate") or "").strip()[:10]
                dur = parse_bgm_duration_sec(obj.get("duration"))
                by_item.setdefault(f"bgm:{sid}", []).append(
                    EpisodeEntry(
                        ep_id=ep_id,
                        key=key,
                        ep_type=ep_type,
                        sort=sort_v,
                        title=name_cn or name_orig,
                        orig_title=name_orig,
                        airdate=airdate,
                        duration_sec=dur,
                    )
                )

    # Deduplicate by key within each subject (preferring lowest ep_id on rare Bangumi dupes)
    cleaned: dict[str, list[EpisodeEntry]] = {}
    for iid, eps in by_item.items():
        eps.sort(key=lambda e: (ep_key_sort_tuple(e.key), e.ep_id))
        seen_k: set[str] = set()
        uniq: list[EpisodeEntry] = []
        for e in eps:
            if e.key not in seen_k:
                seen_k.add(e.key)
                uniq.append(e)
        cleaned[iid] = uniq
    return cleaned


def write_episode_catalog(episodes_by_item: dict[str, list[EpisodeEntry]], out_path: Path) -> int:
    """Atomically write compact `manifest/catalog_episodes.jsonl.gz` (mtime=0 for clean git diffs)."""
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".episodes_", suffix=".tmp", dir=str(out.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    ordered_ids = sorted(episodes_by_item.keys(), key=lambda iid: (parse_bgm_id(iid), iid))
    total_eps = 0
    try:
        if out.suffix == ".gz":
            with open(tmp_path, "wb") as raw_fh:
                with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, compresslevel=9, mtime=0) as gz:
                    for iid in ordered_ids:
                        eps = episodes_by_item[iid]
                        if not eps:
                            continue
                        total_eps += len(eps)
                        main_cnt = sum(1 for e in eps if e.ep_type == 0)
                        rec = {"id": iid, "main_count": main_cnt, "episodes": [e.to_compact_dict() for e in eps]}
                        line = json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n"
                        gz.write(line.encode("utf-8"))
        else:
            with open(tmp_path, "wt", encoding="utf-8", newline="\n") as fh:
                for iid in ordered_ids:
                    eps = episodes_by_item[iid]
                    if not eps:
                        continue
                    total_eps += len(eps)
                    main_cnt = sum(1 for e in eps if e.ep_type == 0)
                    rec = {"id": iid, "main_count": main_cnt, "episodes": [e.to_compact_dict() for e in eps]}
                    fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
        os.replace(tmp_path, out)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return total_eps


def load_episode_catalog(path: Path) -> dict[str, list[EpisodeEntry]]:
    """Load `manifest/catalog_episodes.jsonl.gz` (or `.jsonl`) -> `{item_id: [EpisodeEntry, ...]}`."""
    p = Path(path)
    if not p.exists():
        return {}
    opener = gzip.open if p.suffix == ".gz" else open
    out: dict[str, list[EpisodeEntry]] = {}
    with opener(p, "rt", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            obj = json.loads(s)
            iid = str(obj.get("id") or "").strip()
            if not iid:
                continue
            eps = [EpisodeEntry.from_dict(e) for e in (obj.get("episodes") or ()) if isinstance(e, dict)]
            if eps:
                out[iid] = eps
    return out


def find_default_episode_catalog(manifest_dir: Path) -> Path | None:
    for cand in (manifest_dir / "catalog_episodes.jsonl.gz", manifest_dir / "catalog_episodes.jsonl"):
        if cand.exists():
            return cand
    return None


def _strip_ext(filename: str) -> str:
    leaf = filename.replace("\\", "/").rsplit("/", 1)[-1]
    dot = leaf.rfind(".")
    if dot > 0 and len(leaf) - dot <= 5:
        return leaf[:dot]
    return leaf


def _extract_title_ignore_nums(title_texts: tuple[str, ...]) -> set[str]:
    """Numbers embedded in the anime's own title (e.g. '86', '100', '00') that must NOT be misread as ep #."""
    nums: set[str] = set()
    for t in title_texts:
        if not t:
            continue
        for m in re.finditer(r"(?<![A-Za-z0-9])0*(\d{1,4})(?![A-Za-z0-9])", t):
            nums.add(str(int(m.group(1))))
    return nums


def extract_episode_key(
    raw_text: str,
    *,
    is_movie_or_single: bool = False,
    title_ignore_nums: set[str] | None = None,
    allow_multi_span: bool = True,
) -> str | None:
    """Extract canonical `ep_key` (`"1"`, `"13"`, `"12.5"`, `"sp:1"`, or `"1-4"`) from a filename or video title.

    Returns `None` for non-episode extras (NCOP/NCED/PV/CM/Menu/Trailer) or unparseable noise.
    """
    if not raw_text or not str(raw_text).strip():
        return None
    stem = _strip_ext(str(raw_text).strip()) if "/" in raw_text or re.search(r"\.[a-z0-9]{2,4}$", raw_text, re.I) else str(raw_text).strip()
    folded = fold_cjk(stem)

    if _NON_EP_TITLE_RE.search(folded):
        return None

    # 0. Pure numeric string (common in Bilibili PGC `title` / UGC `part`: "1", "01", "12.5")
    mb = _BARE_NUM_RE.match(folded)
    if mb:
        return format_ep_sort(mb.group(1))

    # 1. Explicit SP / OVA / OAD with number (e.g. "SP01", "OVA 2", "特别篇1")
    msp = _SP_EXPLICIT_RE.search(folded)
    if msp:
        num = msp.group(1) or msp.group(2)
        if num:
            return f"sp:{format_ep_sort(num)}"

    # 2. Explicit S01E13 / S2E04 / S01E12.5
    mse = _SXXEXX_RE.search(folded)
    if mse:
        return format_ep_sort(mse.group(2))

    # 3. Explicit multi-episode span in a single file/video (e.g. "01-04", "第1-2话")
    mspan = _MULTI_EP_SPAN_RE.search(folded)
    if mspan:
        a, b = int(mspan.group(1)), int(mspan.group(2))
        if 1 <= a < b <= 500 and (b - a) <= 60:
            if allow_multi_span:
                return f"{a}-{b}"
            return None

    # 4. Explicit CJK episode marker ("第01话", "第13集", "第12.5话")
    mcjk = _CJK_EP_RE.search(folded)
    if mcjk:
        return format_ep_sort(mcjk.group(1))

    # 5. Explicit Latin episode marker ("EP01", "Ep.13", "Episode 05", "#13")
    mlat = _LATIN_EP_RE.search(folded)
    if mlat:
        return format_ep_sort(mlat.group(1))

    # 6. Strip leading fansub group tags + technical/codec/resolution/year tokens
    cleaned = _LEADING_GROUP_RE.sub(" ", folded)
    cleaned = _TECH_STRIP_RE.sub(" ", cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    # Check if bare SP marker exists (without explicit number)
    if _SP_BARE_RE.search(folded):
        # If there's a standalone number after cleaning, treat as sp:<N>, else sp:1
        m_spn = _BRACKET_EP_RE.search(cleaned) or _DASH_EP_RE.search(cleaned)
        if m_spn:
            return f"sp:{format_ep_sort(m_spn.group(1))}"
        if is_movie_or_single:
            return "sp:1"

    ignore = title_ignore_nums or set()

    # 7. Fansub dash slot: "Title - 13 [1080p]" (most reliable non-explicit fansub convention)
    dash_hits = [format_ep_sort(m.group(1)) for m in _DASH_EP_RE.finditer(cleaned)]
    dash_hits = [h for h in dash_hits if _valid_ep_num(h)]
    if dash_hits:
        return dash_hits[-1]

    # 8. Bracketed episode slot: "[01]" / "[13v2]" / "(05)"
    br_hits = [format_ep_sort(m.group(1)) for m in _BRACKET_EP_RE.finditer(cleaned)]
    br_hits = [h for h in br_hits if _valid_ep_num(h) and h not in ignore]
    if br_hits:
        return br_hits[0]

    # 9. Trailing standalone number after cleaning ("Title 13" or "Title_05")
    tr_hits = [format_ep_sort(m.group(1)) for m in _TRAIL_NUM_RE.finditer(cleaned)]
    tr_hits = [h for h in tr_hits if _valid_ep_num(h) and h not in ignore]
    if len(tr_hits) == 1:
        return tr_hits[0]

    # 10. Single-work fallback (Movie / 1-episode OVA / Short)
    if is_movie_or_single:
        return "1"

    return None


def _valid_ep_num(num_s: str) -> bool:
    try:
        v = float(num_s)
    except ValueError:
        return False
    return 0.0 <= v <= 1500.0


def _folder_season_mismatch(path: str, target_season: int | None) -> bool:
    """Reject files inside a subfolder explicitly belonging to a DIFFERENT season in a franchise boxset."""
    norm = path.replace("\\", "/")
    if "/" not in norm:
        return False
    dir_part = norm.rsplit("/", 1)[0]
    dir_s = extract_season_num(dir_part)
    if dir_s is None:
        return False
    if target_season is not None:
        return dir_s != target_season
    # Target item has no explicit season (usually Season 1): reject Season >= 2 subfolder!
    return dir_s >= 2


def map_torrent_files_to_episodes(
    tc: TorrentCheck,
    *,
    item: CatalogItem,
    episodes: list[EpisodeEntry] | None = None,
    candidate_title: str = "",
) -> list[list[Any]]:
    """Map cryptographically verified `.torrent` video files -> `[[ep_key, file_index, path_in_bt, size_bytes], ...]`.

    Filters out non-video files, NCOP/NCED/PV/CM/Menu extras, and other-season subfolders in boxsets,
    and normalizes continuous Season-2 numbering cleanly when unambiguous against Bangumi's episode table.
    """
    if not tc.passed or not tc.files:
        return []

    main_eps = [e for e in (episodes or ()) if e.ep_type == 0]
    is_single_work = (
        item.platform == "剧场版"
        or (len(main_eps) == 1 and item.platform in ("OVA", "WEB", "其他"))
        or (not main_eps and item.platform in ("剧场版", "其他"))
    )
    target_season = extract_season_num(item.title) or extract_season_num(item.orig)
    item_combo = f"{item.title} {item.orig} {' '.join(item.aliases)}"
    ignore_nums = _extract_title_ignore_nums((item.title, item.orig, *item.aliases))

    # Filter playable non-extra video files belonging to this item's season
    playable: list[dict[str, Any]] = []
    for f in tc.files:
        path = str(f.get("path") or "")
        size = int(f.get("size") or 0)
        if size < 5 * 1024 * 1024:
            continue
        if f.get("extra") or _is_extra_video(path) or is_promo_video_path(path, item_combo):
            continue
        if _folder_season_mismatch(path, target_season):
            continue
        playable.append(f)

    if not playable:
        return []

    # Single-video torrent (common for movies, 1-ep OVAs, and single-episode releases!)
    if len(playable) == 1:
        f0 = playable[0]
        p0 = str(f0["path"])
        ek = (
            extract_episode_key(p0, is_movie_or_single=False, title_ignore_nums=ignore_nums)
            or extract_episode_key(candidate_title, is_movie_or_single=is_single_work, title_ignore_nums=ignore_nums)
            or ("1" if is_single_work else None)
        )
        if ek and VALID_EP_KEY_RE.match(ek):
            return [[ek, int(f0["index"]), p0, int(f0["size"])]]
        return []

    # Multi-file torrent: extract ep_key per playable video file
    raw_mapped: list[tuple[str, int, str, int]] = []
    for f in playable:
        p = str(f["path"])
        ek = extract_episode_key(p, is_movie_or_single=False, title_ignore_nums=ignore_nums)
        if ek and VALID_EP_KEY_RE.match(ek):
            raw_mapped.append((ek, int(f["index"]), p, int(f["size"])))

    if not raw_mapped:
        return []

    # Unambiguous Season-2+ continuous numbering normalization (e.g. files numbered 13..24 while Bangumi S2 is 1..12)
    if main_eps and target_season is not None and target_season >= 2:
        expected_int_sorts = sorted(int(e.sort) for e in main_eps if e.sort == int(e.sort))
        extracted_main_ints = sorted(
            {int(ek) for ek, _, _, _ in raw_mapped if ek.isdigit()}
        )
        if (
            expected_int_sorts
            and len(extracted_main_ints) >= 3
            and expected_int_sorts[0] == 1
            and extracted_main_ints[0] > expected_int_sorts[-1]
        ):
            shift = extracted_main_ints[0] - expected_int_sorts[0]
            shifted_set = {x - shift for x in extracted_main_ints}
            exp_set = set(expected_int_sorts)
            if shifted_set.issubset(exp_set) and len(shifted_set) >= min(3, len(exp_set)):
                raw_mapped = [
                    (str(int(ek) - shift) if ek.isdigit() else ek, idx, p, sz)
                    for ek, idx, p, sz in raw_mapped
                ]

    # Deduplicate same ep_key inside one torrent (e.g., if both 1080p & 720p or v1 & v2 exist, keep largest)
    best_by_key: dict[str, tuple[str, int, str, int]] = {}
    for entry in raw_mapped:
        ek, idx, p, sz = entry
        prev = best_by_key.get(ek)
        if prev is None or sz > prev[3]:
            best_by_key[ek] = entry

    ordered = sorted(best_by_key.values(), key=lambda x: (ep_key_sort_tuple(x[0]), x[1]))
    return [[ek, idx, p, sz] for ek, idx, p, sz in ordered]
