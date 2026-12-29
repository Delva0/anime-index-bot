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
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_UNSCHEDULED_GENRES = frozenset({"未定档", "未确定", "企划中止"})
_NSFW_GENRES = frozenset({"里番", "3D里番", "18禁", "Hentai", "R18"})
_ISO_DATE_RE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")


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
        tags_map: dict[str, list[str]] = {}
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        if "item_tags" in tables:
            for item_id, tag in conn.execute("SELECT id, tag FROM item_tags"):
                tags_map.setdefault(str(item_id), []).append(str(tag))

        items: list[CatalogItem] = []
        for item_id, meta_raw in conn.execute("SELECT id, meta FROM items"):
            meta = json.loads(meta_raw)
            if not isinstance(meta, dict):
                continue
            iid = str(item_id)
            rec = dict(meta)
            rec["id"] = iid
            if iid in tags_map:
                existing_tags = list(rec.get("tags") or [])
                for t in tags_map[iid]:
                    if t not in existing_tags:
                        existing_tags.append(t)
                rec["tags"] = existing_tags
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
        Path(r"D:\Projects\General\select-anything\data\pools\anime.db"),
    ]
    for c in candidates:
        if c.exists():
            return c
    raise FileNotFoundError(
        "No catalog found. Provide `--catalog` or run `anime-index export-catalog --db <anime.db>`."
    )


def export_catalog(db_path: Path, out_path: Path) -> int:
    """Export read-only `anime.db` into deterministic compact `manifest/catalog.jsonl.gz` (or `.jsonl`)."""
    items = load_catalog_sqlite(db_path)
    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".catalog_", suffix=".tmp", dir=str(out.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        if out.suffix == ".gz":
            with open(tmp_path, "wb") as raw_fh:
                with gzip.GzipFile(filename="", mode="wb", fileobj=raw_fh, compresslevel=9, mtime=0) as gz:
                    for it in items:
                        line = json.dumps(it.to_compact_dict(), ensure_ascii=False, separators=(",", ":")) + "\n"
                        gz.write(line.encode("utf-8"))
        else:
            with open(tmp_path, "wt", encoding="utf-8", newline="\n") as fh:
                for it in items:
                    fh.write(json.dumps(it.to_compact_dict(), ensure_ascii=False, separators=(",", ":")) + "\n")
        os.replace(tmp_path, out)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
    return len(items)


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
