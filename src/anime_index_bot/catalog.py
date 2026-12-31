"""Read-only catalog loader for Bangumi `anime.db` and standalone `catalog.jsonl.gz` exports,
plus deterministic stratified sampling and CI shard partitioning.
"""

from __future__ import annotations

import datetime as _dt
import gzip
import json
import os
import random
import re
import sqlite3
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

_UNSCHEDULED_GENRES = frozenset({"未定档", "未确定", "企划中止"})
_NSFW_GENRES = frozenset({"里番", "3D里番", "18禁", "Hentai", "R18"})
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")

BANGUMI_ARCHIVE_API = "https://api.github.com/repos/bangumi/Archive/releases/latest"
_BGM_PLATFORM_NAMES: dict[int, str] = {
    0: "其他",
    1: "TV",
    2: "OVA",
    3: "剧场版",
    5: "WEB",
    2006: "动态漫画",
}
_BGM_NON_JP_REGIONS = frozenset({
    "中国", "国产", "国漫", "中国大陆", "大陆", "台湾", "中国台湾", "香港", "中国香港",
    "欧美", "美国", "美漫", "法国", "英国", "俄罗斯", "苏联", "加拿大", "韩国", "韩漫",
    "德国", "西班牙", "意大利", "澳大利亚", "捷克", "波兰", "巴西", "印度", "泰国",
    "新加坡", "马来西亚", "荷兰", "比利时", "瑞典", "丹麦", "芬兰", "挪威", "爱尔兰",
    "墨西哥", "阿根廷", "新西兰", "乌克兰", "日本以外", "迪士尼", "迪斯尼", "皮克斯", "梦工厂",
})
_BGM_GENRE_NOISE = frozenset({
    "TV", "OVA", "OAD", "WEB", "剧场版", "日本", "中国", "欧美", "美国", "韩国",
    "动态漫画", "R18", "里番", "动画",
})
_BGM_INFOBOX_REGION_RE = re.compile(r"\|\s*(?:制片)?国家/地区\s*=\s*([^\r\n]+)")
_BGM_INFOBOX_ALIAS_BLOCK_RE = re.compile(r"\|\s*别名\s*=\s*\{(.*?)\}", re.S)
_BGM_INFOBOX_ALIAS_ITEM_RE = re.compile(r"\[(?:[^\]|]*\|)?([^\[\]\r\n]+)\]")


def is_item_nsfw(item: CatalogItem | dict[str, Any]) -> bool:
    """Consistent NSFW detection across live search and offline verification."""
    if isinstance(item, CatalogItem):
        return bool(item.nsfw) or any(g in _NSFW_GENRES for g in (*item.genres, *item.tags))
    return bool(item.get("nsfw")) or any(
        g in _NSFW_GENRES for g in (*(item.get("genres") or ()), *(item.get("tags") or ()))
    )


def build_sibling_tv_cutoff_map(catalog: list[CatalogItem]) -> dict[str, str]:
    """For any WEB/OVA/OAD catalog entry that has a later same-title TV adaptation in the catalog,
    return `{item_id: earliest_later_tv_iso_date}` for 100% general TV-era disambiguation."""
    from .rules import fold_cjk

    by_title: dict[str, list[tuple[_dt.date, str, str]]] = {}
    for it in catalog:
        dt = parse_iso_date(it.date)
        if dt is None:
            continue
        plat = (it.platform or "").strip().lower()
        keys: set[str] = set()
        for raw in (it.title, it.orig):
            k = re.sub(r"[\s·・:：!！?？~～〜\-－—–]+", "", fold_cjk(raw))
            if len(k) >= 2:
                keys.add(k)
        for k in keys:
            by_title.setdefault(k, []).append((dt, plat, it.id))

    out: dict[str, str] = {}
    for entries in by_title.values():
        tv_dates = sorted(dt for dt, pl, _ in entries if pl == "tv")
        if not tv_dates:
            continue
        for dt, pl, iid in entries:
            if pl in ("web", "ova", "oad"):
                later = next((td for td in tv_dates if td > dt), None)
                if later is not None:
                    iso = later.isoformat()
                    if iid not in out or iso < out[iid]:
                        out[iid] = iso
    return out


def parse_bgm_id(item_id: str) -> int:
    s = str(item_id or "").strip()
    if s.startswith("bgm:") and s[4:].isdigit():
        return int(s[4:])
    m = re.search(r"(\d+)$", s)
    return int(m.group(1)) if m else 0


def parse_iso_date(date_str: str | None) -> _dt.date | None:
    if not date_str:
        return None
    s = str(date_str).strip()[:10]
    m = _ISO_DATE_RE.match(s)
    if not m:
        return None
    try:
        return _dt.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def shard_name_for_item(year: int | None, date_str: str = "") -> str:
    """Deterministic shard name: `2026`, `2025`, ..., `2000`, `pre2000`, or `unknown`."""
    y: int | None = None
    if isinstance(year, int) and 1900 <= year <= 2100:
        y = year
    elif date_str:
        dt = parse_iso_date(date_str)
        if dt is not None:
            y = dt.year
        elif len(date_str) >= 4 and date_str[:4].isdigit():
            cand = int(date_str[:4])
            if 1900 <= cand <= 2100:
                y = cand
    if y is None:
        return "unknown"
    if y < 2000:
        return "pre2000"
    return str(y)


@dataclass(frozen=True)
class CatalogItem:
    id: str
    bgm_id: int
    title: str
    orig: str = ""
    aliases: tuple[str, ...] = ()
    platform: str = ""
    year: int | None = None
    date: str = ""
    nsfw: bool = False
    genres: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()

    @property
    def shard_name(self) -> str:
        return shard_name_for_item(self.year, self.date)

    def to_compact_dict(self) -> dict[str, Any]:
        d: dict[str, Any] = {
            "id": self.id,
            "title": self.title,
            "orig": self.orig,
            "platform": self.platform,
            "nsfw": self.nsfw,
        }
        if self.year is not None:
            d["year"] = self.year
        if self.date:
            d["date"] = self.date
        if self.aliases:
            d["aliases"] = list(self.aliases)
        if self.genres:
            d["genres"] = list(self.genres)
        if self.tags:
            d["tags"] = list(self.tags)
        return d

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> CatalogItem:
        item_id = str(d.get("id") or "").strip()
        yr_raw = d.get("year")
        yr = int(yr_raw) if isinstance(yr_raw, int) or (isinstance(yr_raw, str) and yr_raw.isdigit()) else None
        date_str = str(d.get("date") or "").strip()
        if yr is None and date_str:
            dt = parse_iso_date(date_str)
            if dt is not None:
                yr = dt.year
        return cls(
            id=item_id,
            bgm_id=parse_bgm_id(item_id),
            title=str(d.get("title") or "").strip(),
            orig=str(d.get("orig") or "").strip(),
            aliases=tuple(str(x).strip() for x in (d.get("aliases") or ()) if str(x).strip()),
            platform=str(d.get("platform") or "").strip(),
            year=yr,
            date=date_str,
            nsfw=bool(d.get("nsfw", False)),
            genres=tuple(str(x).strip() for x in (d.get("genres") or ()) if str(x).strip()),
            tags=tuple(str(x).strip() for x in (d.get("tags") or ()) if str(x).strip()),
        )


def is_unaired(
    item: CatalogItem | dict[str, Any],
    *,
    today: _dt.date | None = None,
) -> bool:
    """Strict unaired check with ZERO future grace window: an item is aired only once `date <= today`."""
    ref_today = today or _dt.date.today()
    if isinstance(item, CatalogItem):
        date_str, year, genres = item.date, item.year, item.genres
    else:
        date_str = str(item.get("date") or "").strip()
        yr_raw = item.get("year")
        year = int(yr_raw) if isinstance(yr_raw, int) or (isinstance(yr_raw, str) and yr_raw.isdigit()) else None
        genres = tuple(item.get("genres") or ())

    dt = parse_iso_date(date_str)
    if dt is not None:
        return dt > ref_today
    if year is not None and year > ref_today.year:
        return True
    if not date_str and year is None and any(g in _UNSCHEDULED_GENRES for g in genres):
        return True
    return False


def load_catalog_sqlite(db_path: Path) -> list[CatalogItem]:
    """Read-only SQLite loader for `select-anything/data/pools/anime.db` (never writes or creates WAL)."""
    p = Path(db_path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"Catalog SQLite DB not found: {p}")
    uri = f"file:{p.as_posix()}?mode=ro"
    conn = sqlite3.connect(uri, uri=True)
    try:
        items: list[CatalogItem] = []
        for item_id, meta_raw in conn.execute("SELECT id, meta FROM items"):
            meta = json.loads(meta_raw)
            if not isinstance(meta, dict):
                continue
            iid = str(item_id)
            rec = dict(meta)
            rec["id"] = iid
            rec.pop("tags", None)
            items.append(CatalogItem.from_dict(rec))
    finally:
        conn.close()

    items.sort(key=lambda x: (x.bgm_id, x.id))
    return items


def load_catalog_jsonl(path: Path) -> list[CatalogItem]:
    """Load catalog from standalone `.jsonl` or `.jsonl.gz` export."""
    p = Path(path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"Catalog JSONL file not found: {p}")
    opener = gzip.open if p.suffix == ".gz" else open
    items: list[CatalogItem] = []
    with opener(p, "rt", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            items.append(CatalogItem.from_dict(json.loads(s)))
    items.sort(key=lambda x: (x.bgm_id, x.id))
    return items


def load_catalog(path: Path) -> list[CatalogItem]:
    p = Path(path)
    if p.suffix.lower() in (".db", ".sqlite", ".sqlite3"):
        return load_catalog_sqlite(p)
    return load_catalog_jsonl(p)


def find_default_catalog(manifest_dir: Path) -> Path:
    """Resolve catalog path in priority order: env -> manifest/catalog.jsonl.gz -> local anime.db."""
    env_p = os.environ.get("ANIME_CATALOG_PATH") or os.environ.get("ANIME_DB_PATH")
    if env_p and Path(env_p).exists():
        return Path(env_p)
    candidates = [
        manifest_dir / "catalog.jsonl.gz",
        manifest_dir / "catalog.jsonl",
    ]
    for c in candidates:
        if c.exists():
            return c
    raise FileNotFoundError(
        "No catalog found. Provide `--catalog` or run `anime-index export-catalog --db <anime.db>`."
    )


def write_catalog_jsonl(items: list[CatalogItem], out_path: Path) -> int:
    """Atomically write deterministic sorted `CatalogItem` list to `.jsonl.gz` or `.jsonl`."""
    ordered = sorted(items, key=lambda x: (x.bgm_id, x.id))
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".catalog_", suffix=".tmp", dir=str(out.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        if out.suffix == ".gz":
            with open(tmp_path, "wb") as raw_fh:
                with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, compresslevel=9, mtime=0) as gz:
                    for it in ordered:
                        line = json.dumps(it.to_compact_dict(), ensure_ascii=False, separators=(",", ":")) + "\n"
                        gz.write(line.encode("utf-8"))
        else:
            with open(tmp_path, "wt", encoding="utf-8", newline="\n") as fh:
                for it in ordered:
                    fh.write(json.dumps(it.to_compact_dict(), ensure_ascii=False, separators=(",", ":")) + "\n")
        os.replace(tmp_path, out)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return len(ordered)


def export_catalog(db_path: Path, out_path: Path) -> int:
    """Export read-only `anime.db` into deterministic compact `manifest/catalog.jsonl.gz` (or `.jsonl`)."""
    items = load_catalog_sqlite(db_path)
    return write_catalog_jsonl(items, out_path)


def _clean_bgm_ws(s: Any) -> str:
    if not s:
        return ""
    return re.sub(r"\s+", " ", str(s)).strip()


def _extract_bgm_aliases(infobox: str) -> tuple[str, ...]:
    if not infobox:
        return ()
    m = _BGM_INFOBOX_ALIAS_BLOCK_RE.search(infobox)
    if not m:
        return ()
    out: list[str] = []
    seen: set[str] = set()
    for raw in _BGM_INFOBOX_ALIAS_ITEM_RE.findall(m.group(1)):
        a = _clean_bgm_ws(raw)
        if a and len(a) <= 100 and a.lower() not in seen:
            seen.add(a.lower())
            out.append(a)
            if len(out) >= 12:
                break
    return tuple(out)


def _is_bgm_non_jp(obj: dict[str, Any]) -> bool:
    mt = set(obj.get("meta_tags") or [])
    if "日本" in mt:
        return False
    if mt & _BGM_NON_JP_REGIONS:
        return True
    utags = {t["name"] for t in (obj.get("tags") or [])[:15] if isinstance(t, dict) and t.get("name")}
    if "日本" in utags:
        return False
    if utags & _BGM_NON_JP_REGIONS:
        return True
    infobox = str(obj.get("infobox") or "")
    m = _BGM_INFOBOX_REGION_RE.search(infobox)
    if m:
        val = m.group(1)
        if "日本" in val:
            return False
        if any(reg in val for reg in _BGM_NON_JP_REGIONS):
            return True
    if obj.get("platform") == 2006:
        return True
    return False


def parse_bangumi_archive_zip(archive_path: Path) -> list[CatalogItem]:
    """Parse Japanese anime subjects (`type == 2`) from an official `bangumi/Archive` zip dump."""
    items: list[CatalogItem] = []
    with zipfile.ZipFile(archive_path) as zf:
        with zf.open("subject.jsonlines") as fh:
            for line in fh:
                obj = json.loads(line)
                if obj.get("type") != 2:
                    continue
                if _is_bgm_non_jp(obj):
                    continue
                sid = int(obj["id"])
                date_str = _clean_bgm_ws(obj.get("date"))
                year = int(date_str[:4]) if len(date_str) >= 4 and date_str[:4].isdigit() else None

                genres: list[str] = []
                gseen: set[str] = set()
                for mt in obj.get("meta_tags") or []:
                    if mt and mt not in _BGM_GENRE_NOISE and mt not in gseen:
                        gseen.add(mt)
                        genres.append(str(mt))
                for t in (obj.get("tags") or [])[:8]:
                    tn = t.get("name") if isinstance(t, dict) else None
                    if tn and tn not in _BGM_GENRE_NOISE and not str(tn).isdigit() and len(str(tn)) <= 12 and tn not in gseen:
                        gseen.add(tn)
                        genres.append(str(tn))
                        if len(genres) >= 10:
                            break

                title = _clean_bgm_ws(obj.get("name_cn")) or _clean_bgm_ws(obj.get("name"))
                orig = _clean_bgm_ws(obj.get("name"))
                if not title and not orig:
                    continue
                items.append(
                    CatalogItem(
                        id=f"bgm:{sid}",
                        bgm_id=sid,
                        title=title,
                        orig=orig,
                        aliases=_extract_bgm_aliases(str(obj.get("infobox") or "")),
                        platform=_BGM_PLATFORM_NAMES.get(int(obj.get("platform") or 0), "其他"),
                        year=year,
                        date=date_str,
                        nsfw=bool(obj.get("nsfw")),
                        genres=tuple(genres),
                    )
                )
    items.sort(key=lambda x: (x.bgm_id, x.id))
    return items


def update_catalog_from_bangumi_archive(
    out_path: Path,
    *,
    archive_path: Path | None = None,
    proxy_url: str | None = None,
) -> dict[str, Any]:
    """Download latest official `bangumi/Archive` dump (or read `archive_path`) and monotonically
    update `manifest/catalog.jsonl.gz` without ever removing existing IDs."""
    out = Path(out_path)
    existing: dict[str, CatalogItem] = {}
    if out.exists():
        for it in load_catalog_jsonl(out):
            existing[it.id] = it

    tmp_zip: Path | None = None
    asset_name = ""
    try:
        if archive_path is not None:
            zip_path = Path(archive_path)
            asset_name = zip_path.name
        else:
            headers = {"User-Agent": "anime-index-bot/0.1"}
            gh_tok = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
            if gh_tok:
                headers["Authorization"] = f"Bearer {gh_tok}"
            client_kwargs: dict[str, Any] = {
                "timeout": httpx.Timeout(60.0, connect=15.0),
                "follow_redirects": True,
                "headers": headers,
            }
            if proxy_url:
                client_kwargs["proxy"] = proxy_url
            with httpx.Client(**client_kwargs) as client:
                rel = client.get(BANGUMI_ARCHIVE_API)
                rel.raise_for_status()
                zips = sorted(
                    (a for a in (rel.json().get("assets") or []) if str(a.get("name", "")).endswith(".zip")),
                    key=lambda a: a["name"],
                )
                if not zips:
                    raise RuntimeError("No .zip asset found in bangumi/Archive latest release")
                latest = zips[-1]
                asset_name = str(latest["name"])
                fd, tmp_name = tempfile.mkstemp(prefix="bgm_archive_", suffix=".zip")
                os.close(fd)
                tmp_zip = Path(tmp_name)
                with client.stream("GET", latest["browser_download_url"], timeout=300.0) as resp:
                    resp.raise_for_status()
                    with open(tmp_zip, "wb") as fh:
                        for chunk in resp.iter_bytes(chunk_size=1024 * 256):
                            fh.write(chunk)
            zip_path = tmp_zip

        fresh_items = parse_bangumi_archive_zip(zip_path)
        # Also extract authoritative Bangumi episode metadata (`manifest/catalog_episodes.jsonl.gz`)
        # from the exact same weekly zip at zero extra network cost!
        from .episodes import parse_bangumi_episodes_zip, write_episode_catalog

        allowed_ids = {it.bgm_id for it in existing.values()} | {it.bgm_id for it in fresh_items}
        ep_map = parse_bangumi_episodes_zip(zip_path, allowed_bgm_ids=allowed_ids)
        ep_out = out.parent / ("catalog_episodes.jsonl.gz" if out.suffix == ".gz" else "catalog_episodes.jsonl")
        ep_total = write_episode_catalog(ep_map, ep_out) if ep_map else 0
    finally:
        if tmp_zip is not None and tmp_zip.exists():
            try:
                tmp_zip.unlink()
            except OSError:
                pass

    merged = dict(existing)
    added = 0
    updated = 0
    for it in fresh_items:
        prev = merged.get(it.id)
        if prev is None:
            merged[it.id] = it
            added += 1
        else:
            # Preserve any existing aliases that might not be in the new dump, while updating metadata
            alias_merged = list(it.aliases)
            seen_a = {a.lower() for a in alias_merged}
            for old_a in prev.aliases:
                if old_a.lower() not in seen_a:
                    seen_a.add(old_a.lower())
                    alias_merged.append(old_a)
            new_it = CatalogItem(
                id=it.id,
                bgm_id=it.bgm_id,
                title=it.title or prev.title,
                orig=it.orig or prev.orig,
                aliases=tuple(alias_merged[:16]),
                platform=it.platform or prev.platform,
                year=it.year if it.year is not None else prev.year,
                date=it.date or prev.date,
                nsfw=it.nsfw or prev.nsfw,
                genres=it.genres or prev.genres,
                tags=prev.tags,
            )
            if new_it != prev:
                merged[it.id] = new_it
                updated += 1

    total = write_catalog_jsonl(list(merged.values()), out)
    return {
        "asset": asset_name,
        "previous": len(existing),
        "parsed": len(fresh_items),
        "added": added,
        "updated": updated,
        "total": total,
        "episodes_total": ep_total,
        "episodes_subjects": len(ep_map),
    }


def _era_bucket(item: CatalogItem, ref_year: int) -> str:
    if item.year is None:
        return "unknown"
    if item.year >= ref_year:
        return f"{ref_year}+"
    if item.year >= ref_year - 2:
        return f"{ref_year - 2}-{ref_year - 1}"
    if item.year >= 2015:
        return "2015-recent"
    if item.year >= 2000:
        return "2000-2014"
    return "pre2000"


def _category_bucket(item: CatalogItem) -> str:
    if item.nsfw:
        return "NSFW"
    if item.platform in ("TV", "剧场版", "WEB", "OVA"):
        return item.platform
    return "其他"


def sample_stratified(
    items: list[CatalogItem],
    n: int,
    *,
    seed: int = 42,
    today: _dt.date | None = None,
) -> list[CatalogItem]:
    """Deterministic stratified sample across `(era, platform/NSFW)` buckets."""
    if n <= 0 or not items:
        return []
    ordered = sorted(items, key=lambda x: (x.bgm_id, x.id))
    if n >= len(ordered):
        return ordered

    ref_year = (today or _dt.date.today()).year
    strata: dict[tuple[str, str], list[CatalogItem]] = {}
    for it in ordered:
        key = (_era_bucket(it, ref_year), _category_bucket(it))
        strata.setdefault(key, []).append(it)

    keys = sorted(strata.keys())
    total = len(ordered)
    rng = random.Random(seed)

    # Guarantee 1 item per non-empty stratum when n >= len(keys), allocate remainder proportionally
    alloc: dict[tuple[str, str], int] = {k: 0 for k in keys}
    if n >= len(keys):
        for k in keys:
            alloc[k] = 1
        rem = n - len(keys)
    else:
        rem = n

    if rem > 0:
        capacities = {k: len(strata[k]) - alloc[k] for k in keys}
        cap_total = sum(capacities.values())
        exact = {k: (rem * capacities[k] / cap_total) if cap_total > 0 else 0.0 for k in keys}
        for k in keys:
            add = min(capacities[k], int(exact[k]))
            alloc[k] += add
            rem -= add
        # Largest-remainder tie-break deterministically by stratum key
        fracs = sorted(keys, key=lambda k: (-(exact[k] - int(exact[k])), k))
        for k in fracs:
            if rem <= 0:
                break
            if alloc[k] < len(strata[k]):
                alloc[k] += 1
                rem -= 1

    picked: list[CatalogItem] = []
    for k in keys:
        k_cnt = alloc[k]
        if k_cnt <= 0:
            continue
        bucket = strata[k]
        if k_cnt >= len(bucket):
            picked.extend(bucket)
        else:
            picked.extend(rng.sample(bucket, k_cnt))

    picked.sort(key=lambda x: (x.bgm_id, x.id))
    return picked


def partition_shard(items: list[CatalogItem], shard_spec: str) -> list[CatalogItem]:
    """Deterministic 1-indexed shard split (`K/M`, where `1 <= K <= M`)."""
    m = re.fullmatch(r"\s*(\d+)\s*/\s*(\d+)\s*", shard_spec or "")
    if not m:
        raise ValueError(f"Invalid --shard spec {shard_spec!r}; expected K/M (e.g. 1/8)")
    k, total = int(m.group(1)), int(m.group(2))
    if total < 1 or k < 1 or k > total:
        raise ValueError(f"Invalid --shard range {k}/{total}; require 1 <= K <= M")
    ordered = sorted(items, key=lambda x: (x.bgm_id, x.id))
    return [it for idx, it in enumerate(ordered) if (idx % total) == (k - 1)]
