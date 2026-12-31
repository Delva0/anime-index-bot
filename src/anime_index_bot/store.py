"""Deterministic sharded JSONL multi-kind full-pool store (Schema v3: BT + Bilibili + YouTube),
`overrides.json` engine (pins & blacklists), monotonic matrix shard merger, `video_links.db`
web-source importer, and compact read-only SQLite release compiler (`dist/anime_pool.db`).
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import sqlite3
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import SCHEMA_VERSION
from .catalog import CatalogItem, is_unaired, parse_bgm_id, shard_name_for_item
from .episodes import (
    VALID_EP_KEY_RE,
    EpisodeEntry,
    ep_key_sort_tuple,
    find_default_episode_catalog,
    load_episode_catalog,
)
from .rules import (
    DEFAULT_MAX_CANDIDATES,
    DEFAULT_TRACKERS,
    merge_candidate_lists,
    normalize_info_hash,
    select_full_pool_candidates,
)

VALID_WEB_PLATFORMS = frozenset({"bilibili", "youtube"})
VALID_WEB_KINDS = frozenset({
    "bili_pgc",
    "bili_ugc_multip",
    "bili_ugc_single",
    "bili_stitched",
    "yt_playlist",
    "yt_video",
})
VALID_WEB_ACCESS_TIERS = frozenset({
    "free_public",
    "free_geo_restricted",
    "vip_pgc",
    "members_only",
})
_ACCESS_TIER_ORDER: dict[str, int] = {
    "free_public": 0,
    "free_geo_restricted": 1,
    "vip_pgc": 2,
    "members_only": 3,
}


def normalize_ep_map(raw_ep_map: Any, *, default_access_tier: str = "free_public") -> dict[str, dict[str, Any]]:
    """Normalize and deterministically sort a Schema v4 per-episode `ep_map`."""
    if not isinstance(raw_ep_map, dict):
        return {}
    cleaned: dict[str, dict[str, Any]] = {}
    for k, v in raw_ep_map.items():
        ek = str(k or "").strip()
        if not ek or not VALID_EP_KEY_RE.match(ek) or not isinstance(v, dict):
            continue
        u = str(v.get("url") or "").strip()
        if not u:
            continue
        rngs = v.get("ranges")
        if not isinstance(rngs, list) or not rngs:
            rngs = [[0, 0]]
        acc = str(v.get("access_tier") or default_access_tier).strip()
        if acc not in VALID_WEB_ACCESS_TIERS:
            acc = default_access_tier
        cleaned[ek] = {"url": u, "ranges": rngs, "access_tier": acc}
    return {k: cleaned[k] for k in sorted(cleaned.keys(), key=ep_key_sort_tuple)}


def normalize_web_source(raw: dict[str, Any], *, today_iso: str = "") -> dict[str, Any] | None:
    """Normalize one Bilibili/YouTube source dict into compact canonical Schema v3 form."""
    if not isinstance(raw, dict):
        return None
    platform = str(raw.get("platform") or "").strip().lower()
    source_key = str(raw.get("source_key") or "").strip()
    url = str(raw.get("url") or raw.get("url_primary") or "").strip()
    if not platform or not url:
        return None
    if not source_key:
        source_key = f"{platform}:{url}"

    ref_day = today_iso or _dt.date.today().isoformat()
    segs_raw = raw.get("segments")
    if segs_raw is None and isinstance(raw.get("segments_json"), str):
        try:
            segs_raw = json.loads(raw["segments_json"])
        except Exception:
            segs_raw = []
    segments = segs_raw if isinstance(segs_raw, list) else []

    eps_raw = raw.get("eps")
    if isinstance(eps_raw, (list, tuple)) and len(eps_raw) == 2:
        matched_eps, expected_eps = int(eps_raw[0] or 0), int(eps_raw[1] or 0)
    else:
        matched_eps = int(raw.get("matched_eps") or 0)
        expected_eps = int(raw.get("expected_eps") or 0)

    height_raw = raw.get("height") if "height" in raw else raw.get("quality_height")
    height = int(height_raw) if isinstance(height_raw, int) and height_raw > 0 else None

    region_val = raw.get("region")
    if region_val is None and isinstance(raw.get("region_json"), str) and raw["region_json"].strip():
        try:
            region_val = json.loads(raw["region_json"])
        except Exception:
            region_val = None

    first_seen = str(raw.get("first_seen") or "").strip()[:10] or ref_day
    last_seen = str(raw.get("last_seen") or "").strip()[:10] or first_seen

    out: dict[str, Any] = {
        "source_key": source_key,
        "platform": platform,
        "kind": str(raw.get("kind") or "").strip(),
        "source_tier": str(raw.get("source_tier") or "").strip(),
        "access_tier": str(raw.get("access_tier") or "free_public").strip(),
        "stage": str(raw.get("stage") or "").strip(),
        "url": url,
        "segments": segments,
        "title": str(raw.get("title") or "").strip(),
        "channel": str(raw.get("channel") or "").strip(),
        "eps": [matched_eps, expected_eps],
        "ttl": str(raw.get("ttl") or raw.get("ttl_class") or "long_term").strip(),
        "score": round(float(raw.get("score") or 0.0), 2),
        "first_seen": first_seen,
        "last_seen": last_seen,
    }
    if height is not None:
        out["height"] = height
    audio_lang = str(raw.get("audio_lang") or "").strip()
    if audio_lang:
        out["audio_lang"] = audio_lang
    if region_val is not None:
        out["region"] = region_val
    if raw.get("pinned"):
        out["pinned"] = True
    ep_map = normalize_ep_map(raw.get("ep_map"), default_access_tier=out["access_tier"])
    if ep_map:
        out["ep_map"] = ep_map
    else:
        ems = str(raw.get("ep_map_status") or "").strip()
        if ems in ("unavailable", "unmappable"):
            out["ep_map_status"] = ems
    return out


def sort_web_sources(sources: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deterministically sort web sources: pinned -> free before paid -> score desc -> platform -> key."""
    return sorted(
        sources,
        key=lambda w: (
            0 if w.get("pinned") else 1,
            _ACCESS_TIER_ORDER.get(str(w.get("access_tier") or ""), 9),
            -float(w.get("score") or 0.0),
            str(w.get("platform") or ""),
            str(w.get("source_key") or ""),
        ),
    )


def merge_web_source_lists(
    existing: list[dict[str, Any]],
    incoming: list[dict[str, Any]],
    *,
    today_iso: str = "",
) -> list[dict[str, Any]]:
    """Monotonically union two web-source lists keyed by `(platform, source_key)`."""
    ref_day = today_iso or _dt.date.today().isoformat()
    by_key: dict[tuple[str, str], dict[str, Any]] = {}

    for raw in existing or []:
        norm = normalize_web_source(raw, today_iso=ref_day)
        if norm is None:
            continue
        by_key[(norm["platform"], norm["source_key"])] = norm

    for raw in incoming or []:
        norm = normalize_web_source(raw, today_iso=ref_day)
        if norm is None:
            continue
        k = (norm["platform"], norm["source_key"])
        cur = by_key.get(k)
        if cur is None:
            by_key[k] = norm
            continue
        merged = dict(norm)
        merged["first_seen"] = min(str(cur.get("first_seen") or norm["first_seen"]), norm["first_seen"])
        merged["last_seen"] = max(str(cur.get("last_seen") or norm["last_seen"]), norm["last_seen"])
        if cur.get("pinned") or norm.get("pinned"):
            merged["pinned"] = True
        if not merged.get("segments") and cur.get("segments"):
            merged["segments"] = cur["segments"]
        # Monotonically union per-episode `ep_map` (incoming overrides same ep_key, preserves others)
        cur_em = cur.get("ep_map") if isinstance(cur.get("ep_map"), dict) else {}
        inc_em = norm.get("ep_map") if isinstance(norm.get("ep_map"), dict) else {}
        if cur_em or inc_em:
            union_em = dict(cur_em)
            union_em.update(inc_em)
            merged["ep_map"] = normalize_ep_map(union_em, default_access_tier=merged["access_tier"])
            merged.pop("ep_map_status", None)
        elif not merged.get("ep_map_status") and cur.get("ep_map_status"):
            merged["ep_map_status"] = cur["ep_map_status"]
        by_key[k] = merged

    return sort_web_sources(list(by_key.values()))


@dataclass
class Overrides:
    pins: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    blacklist_hashes: set[str] = field(default_factory=set)
    blacklist_by_item: dict[str, set[str]] = field(default_factory=dict)
    blacklist_web_keys: set[str] = field(default_factory=set)
    blacklist_web_by_item: dict[str, set[str]] = field(default_factory=dict)

    def is_blacklisted(self, item_id: str, info_hash: str) -> bool:
        ih = (info_hash or "").strip().lower()
        if not ih:
            return False
        if ih in self.blacklist_hashes:
            return True
        return ih in self.blacklist_by_item.get(item_id, set())

    def blacklisted_for(self, item_id: str) -> set[str]:
        out = set(self.blacklist_hashes)
        out.update(self.blacklist_by_item.get(item_id, set()))
        return out

    def is_web_blacklisted(self, item_id: str, source_key: str) -> bool:
        sk = (source_key or "").strip()
        if not sk:
            return False
        if sk in self.blacklist_web_keys:
            return True
        return sk in self.blacklist_web_by_item.get(item_id, set())


def load_overrides(path: Path) -> Overrides:
    p = Path(path)
    if not p.exists():
        return Overrides()
    raw = json.loads(p.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"overrides.json must be a JSON object: {p}")

    pins_out: dict[str, list[dict[str, Any]]] = {}
    for iid, val in (raw.get("pins") or {}).items():
        if isinstance(val, dict):
            pins_out[str(iid)] = [val]
        elif isinstance(val, list):
            pins_out[str(iid)] = [x for x in val if isinstance(x, dict)]

    bl_global: set[str] = set()
    for h in raw.get("blacklist_hashes") or []:
        ih = normalize_info_hash(str(h))
        if ih:
            bl_global.add(ih)

    bl_item: dict[str, set[str]] = {}
    for iid, hashes in (raw.get("blacklist_by_item") or {}).items():
        s: set[str] = set()
        for h in hashes or []:
            ih = normalize_info_hash(str(h))
            if ih:
                s.add(ih)
        if s:
            bl_item[str(iid)] = s

    bl_web_global = {str(k).strip() for k in (raw.get("blacklist_web_keys") or []) if str(k).strip()}
    bl_web_item: dict[str, set[str]] = {}
    for iid, keys in (raw.get("blacklist_web_by_item") or {}).items():
        ws = {str(k).strip() for k in (keys or []) if str(k).strip()}
        if ws:
            bl_web_item[str(iid)] = ws

    return Overrides(
        pins=pins_out,
        blacklist_hashes=bl_global,
        blacklist_by_item=bl_item,
        blacklist_web_keys=bl_web_global,
        blacklist_web_by_item=bl_web_item,
    )


def apply_overrides_to_record(
    record: dict[str, Any],
    overrides: Overrides,
    *,
    max_candidates: int = DEFAULT_MAX_CANDIDATES,
) -> dict[str, Any]:
    """Apply blacklists and manual pinned candidate overrides cleanly to one v3 multi-kind record."""
    rec = dict(record)
    iid = str(rec.get("id") or "")
    today_iso = str(rec.get("checked_at") or "")[:10] or _dt.date.today().isoformat()
    cands = [dict(c) for c in (rec.get("candidates") or []) if isinstance(c, dict)]
    webs = [dict(w) for w in (rec.get("web_sources") or []) if isinstance(w, dict)]

    # 1. Remove any blacklisted BT hashes & web source_keys
    filtered = [c for c in cands if not overrides.is_blacklisted(iid, str(c.get("info_hash") or ""))]
    filtered_webs = [
        w for w in webs if not overrides.is_web_blacklisted(iid, str(w.get("source_key") or ""))
    ]

    # 2. Merge any pinned overrides (BT or web)
    pin_entries = overrides.pins.get(iid) or []
    pinned_bt: list[dict[str, Any]] = []
    pinned_web: list[dict[str, Any]] = []
    for pe in pin_entries:
        plat = str(pe.get("platform") or "").strip().lower()
        if plat in VALID_WEB_PLATFORMS:
            sk = str(pe.get("source_key") or "").strip()
            if sk and overrides.is_web_blacklisted(iid, sk):
                continue
            w_copy = dict(pe)
            w_copy["pinned"] = True
            norm_w = normalize_web_source(w_copy, today_iso=today_iso)
            if norm_w is not None:
                pinned_web.append(norm_w)
            continue
        ih = normalize_info_hash(str(pe.get("info_hash") or pe.get("magnet") or ""))
        if not ih or overrides.is_blacklisted(iid, ih):
            continue
        title_s = str(pe.get("title") or "").strip() or f"Pinned ({ih[:8]})"
        p_copy: dict[str, Any] = {
            "info_hash": ih,
            "title": title_s,
            "group": str(pe.get("group") or ""),
            "trackers": list(pe.get("trackers") or ["manual_pin"]),
            "torrent_url": pe.get("torrent_url") or None,
            "page_url": pe.get("page_url") or None,
            "published": str(pe.get("published") or ""),
            "size_bytes": int(pe.get("size_bytes") or 0),
            "seeders": int(pe.get("seeders") or 0),
            "leechers": int(pe.get("leechers") or 0),
            "downloads": int(pe.get("downloads") or 0),
            "trusted": bool(pe.get("trusted", True)),
            "meta": dict(pe.get("meta") or {}) if isinstance(pe.get("meta"), dict) else {},
            "relevance": float(pe.get("relevance") or 1.0),
            "first_seen": str(pe.get("first_seen") or today_iso),
            "last_seen": str(pe.get("last_seen") or today_iso),
            "pinned": True,
        }
        pinned_bt.append(p_copy)

    if pinned_bt:
        filtered = merge_candidate_lists(filtered, pinned_bt, today_iso=today_iso)
    filtered = select_full_pool_candidates(filtered, max_candidates=max_candidates)
    rec["candidates"] = filtered

    if pinned_web:
        filtered_webs = merge_web_source_lists(filtered_webs, pinned_web, today_iso=today_iso)
    elif filtered_webs:
        filtered_webs = sort_web_sources(
            [w for w in (normalize_web_source(x, today_iso=today_iso) for x in filtered_webs) if w is not None]
        )

    if rec.get("status") == "unaired":
        rec["candidates"] = []
        rec.pop("web_sources", None)
        return rec

    if filtered_webs:
        rec["web_sources"] = filtered_webs
    else:
        rec.pop("web_sources", None)

    if filtered or filtered_webs:
        rec["status"] = "ok"
    else:
        if rec.get("status") == "ok":
            notes = list(rec.get("audit_notes") or [])
            if "all_candidates_filtered_by_override" not in notes:
                notes.append("all_candidates_filtered_by_override")
            rec["audit_notes"] = notes
        rec["status"] = "missing"
    return rec


def iter_shard_files(shards_dir: Path) -> list[Path]:
    d = Path(shards_dir)
    if not d.exists():
        return []
    return sorted(p for p in d.glob("*.jsonl") if p.is_file())


def read_shard(shard_path: Path) -> list[dict[str, Any]]:
    p = Path(shard_path)
    if not p.exists():
        return []
    out: list[dict[str, Any]] = []
    with open(p, "rt", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            out.append(json.loads(s))
    return out


def write_shard_atomic(shard_path: Path, records: list[dict[str, Any]]) -> None:
    p = Path(shard_path)
    p.parent.mkdir(parents=True, exist_ok=True)
    ordered = sorted(records, key=lambda r: (parse_bgm_id(str(r.get("id") or "")), str(r.get("id") or "")))
    fd, tmp_name = tempfile.mkstemp(prefix=f".{p.stem}_", suffix=".tmp", dir=str(p.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        with open(tmp_path, "wt", encoding="utf-8", newline="\n") as fh:
            for rec in ordered:
                fh.write(json.dumps(rec, ensure_ascii=False, separators=(",", ":")) + "\n")
        os.replace(tmp_path, p)
    finally:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass


def load_all_manifest_records(shards_dir: Path) -> dict[str, dict[str, Any]]:
    """Load all records across all shards keyed by item `id`."""
    out: dict[str, dict[str, Any]] = {}
    for sp in iter_shard_files(shards_dir):
        for rec in read_shard(sp):
            iid = str(rec.get("id") or "")
            if iid:
                out[iid] = rec
    return out


def upsert_manifest_records(shards_dir: Path, updates: dict[str, dict[str, Any]]) -> list[Path]:
    """Deterministically upsert records into their target year shards with atomic writes."""
    if not updates:
        return []
    d = Path(shards_dir)
    d.mkdir(parents=True, exist_ok=True)

    existing_loc: dict[str, str] = {}
    shard_cache: dict[str, dict[str, dict[str, Any]]] = {}
    for sp in iter_shard_files(d):
        sname = sp.stem
        rows = read_shard(sp)
        rmap: dict[str, dict[str, Any]] = {}
        for rec in rows:
            iid = str(rec.get("id") or "")
            if iid:
                rmap[iid] = rec
                existing_loc[iid] = sname
        shard_cache[sname] = rmap

    dirty_shards: set[str] = set()
    for iid, rec in updates.items():
        target_shard = shard_name_for_item(rec.get("year"), str(rec.get("date") or ""))
        prev_shard = existing_loc.get(iid)
        if prev_shard and prev_shard != target_shard and prev_shard in shard_cache:
            shard_cache[prev_shard].pop(iid, None)
            dirty_shards.add(prev_shard)
        shard_cache.setdefault(target_shard, {})[iid] = rec
        dirty_shards.add(target_shard)

    written: list[Path] = []
    for sname in sorted(dirty_shards):
        sp = d / f"{sname}.jsonl"
        recs = list(shard_cache.get(sname, {}).values())
        if recs:
            write_shard_atomic(sp, recs)
            written.append(sp)
        elif sp.exists():
            sp.unlink()
    return written


def merge_shard_dirs(
    source_dirs: list[Path],
    target_shards_dir: Path,
    *,
    max_candidates: int = DEFAULT_MAX_CANDIDATES,
) -> int:
    """Deterministically merge shard outputs from parallel matrix runners with monotonic union
    of BOTH BT `info_hash` candidates AND Bilibili/YouTube `web_sources`."""
    merged: dict[str, dict[str, Any]] = load_all_manifest_records(target_shards_dir)

    for sdir in source_dirs:
        for sp in iter_shard_files(sdir):
            for rec in read_shard(sp):
                iid = str(rec.get("id") or "")
                if not iid:
                    continue
                cur = merged.get(iid)
                if cur is None:
                    merged[iid] = rec
                    continue
                # Preserve unaired strictly if latest record says unaired
                newer = rec if str(rec.get("checked_at") or "") >= str(cur.get("checked_at") or "") else cur
                older = cur if newer is rec else rec
                out_rec = dict(newer)
                out_rec["schema_version"] = SCHEMA_VERSION
                if out_rec.get("status") != "unaired":
                    today_iso = str(out_rec.get("checked_at") or "")[:10]
                    u_cands = merge_candidate_lists(
                        list(older.get("candidates") or []),
                        list(newer.get("candidates") or []),
                        today_iso=today_iso,
                    )
                    u_cands = select_full_pool_candidates(u_cands, max_candidates=max_candidates)
                    u_webs = merge_web_source_lists(
                        list(older.get("web_sources") or []),
                        list(newer.get("web_sources") or []),
                        today_iso=today_iso,
                    )
                    out_rec["candidates"] = u_cands
                    if u_webs:
                        out_rec["web_sources"] = u_webs
                    else:
                        out_rec.pop("web_sources", None)
                    out_rec["status"] = "ok" if (u_cands or u_webs) else "missing"
                else:
                    out_rec["candidates"] = []
                    out_rec.pop("web_sources", None)
                merged[iid] = out_rec

    upsert_manifest_records(target_shards_dir, merged)
    return len(merged)


def _load_incoming_web_links(source_path: Path, *, today_iso: str) -> dict[str, list[dict[str, Any]]]:
    """Read verified Bilibili/YouTube links from `video_links.db` (SQLite `links` table)
    or compact JSON (`anime_links_compact.json`)."""
    p = Path(source_path).resolve()
    if not p.exists():
        raise FileNotFoundError(f"Web links source not found: {p}")

    by_item: dict[str, list[dict[str, Any]]] = {}
    if p.suffix.lower() in (".db", ".sqlite", ".sqlite3"):
        conn = sqlite3.connect(f"file:{p.as_posix()}?mode=ro", uri=True)
        conn.row_factory = sqlite3.Row
        try:
            for row in conn.execute(
                "SELECT item_id, source_key, platform, kind, source_tier, access_tier, stage, "
                "url_primary, segments_json, title, channel, matched_eps, expected_eps, "
                "quality_height, audio_lang, region_json, ttl_class, score, verified_at "
                "FROM links ORDER BY bgm_id, score DESC"
            ):
                d = dict(row)
                iid = str(d.get("item_id") or "").strip()
                if not iid:
                    continue
                v_ts = d.get("verified_at")
                seen_day = today_iso
                if isinstance(v_ts, (int, float)) and v_ts > 0:
                    try:
                        seen_day = _dt.datetime.fromtimestamp(float(v_ts), tz=_dt.timezone.utc).strftime("%Y-%m-%d")
                    except Exception:
                        seen_day = today_iso
                d["first_seen"] = seen_day
                d["last_seen"] = seen_day
                norm = normalize_web_source(d, today_iso=seen_day)
                if norm is not None:
                    by_item.setdefault(iid, []).append(norm)
        finally:
            conn.close()
    else:
        raw = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError(f"Web links JSON must be an object keyed by item_id: {p}")
        for iid, entries in raw.items():
            if not isinstance(entries, list):
                continue
            for ent in entries:
                norm = normalize_web_source(ent, today_iso=today_iso)
                if norm is not None:
                    by_item.setdefault(str(iid), []).append(norm)
    return by_item


def import_web_links_to_manifest(
    manifest_dir: Path,
    source_path: Path,
    *,
    catalog_by_id: dict[str, CatalogItem] | None = None,
    today: _dt.date | None = None,
    upgrade_all_schema: bool = True,
) -> dict[str, Any]:
    """Monotonically import verified Bilibili/YouTube links into Schema v3 sharded manifest.

    Preserves all existing BT `candidates`, strictly blocks `unaired` items (`0` future leaks),
    applies `overrides.json`, and upgrades records to `schema_version = 3`.
    """
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    ref_today = today or _dt.date.today()
    today_iso = ref_today.isoformat()
    checked_at = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    overrides = load_overrides(mdir / "overrides.json")

    incoming = _load_incoming_web_links(source_path, today_iso=today_iso)
    existing = load_all_manifest_records(shards_dir)

    stats = {
        "incoming_items": len(incoming),
        "incoming_links": sum(len(v) for v in incoming.values()),
        "imported_items": 0,
        "imported_links": 0,
        "newly_ok_items": 0,
        "multi_source_items": 0,
        "skipped_unaired": 0,
        "skipped_unknown_id": 0,
        "schema_upgraded": 0,
    }
    updates: dict[str, dict[str, Any]] = {}

    # 1. Optionally upgrade all existing records cleanly to Schema v3
    if upgrade_all_schema:
        for iid, rec in existing.items():
            if rec.get("schema_version") != SCHEMA_VERSION:
                rec2 = dict(rec)
                rec2["schema_version"] = SCHEMA_VERSION
                updates[iid] = rec2
                stats["schema_upgraded"] += 1

    # 2. Merge incoming Bilibili / YouTube links monotonically
    for iid, new_webs in incoming.items():
        cur = updates.get(iid) or existing.get(iid)
        cat_it = catalog_by_id.get(iid) if catalog_by_id else None

        if cur is None and cat_it is None:
            stats["skipped_unknown_id"] += 1
            continue

        # Strict unaired gate (zero future / unscheduled leaks!)
        if (cur is not None and cur.get("status") == "unaired") or (
            cat_it is not None and is_unaired(cat_it, today=ref_today)
        ):
            stats["skipped_unaired"] += 1
            continue

        if cur is None:
            assert cat_it is not None
            rec = {
                "schema_version": SCHEMA_VERSION,
                "id": cat_it.id,
                "title": cat_it.title,
                "orig": cat_it.orig,
                "platform": cat_it.platform,
                "year": cat_it.year,
                "date": cat_it.date,
                "nsfw": cat_it.nsfw,
                "status": "missing",
                "checked_at": checked_at,
                "queries": {},
                "candidates": [],
                "audit_notes": [],
                "reject_summary": {},
            }
        else:
            rec = dict(cur)
            rec["schema_version"] = SCHEMA_VERSION

        was_ok = rec.get("status") == "ok"
        has_bt = bool(rec.get("candidates"))
        merged_webs = merge_web_source_lists(
            list(rec.get("web_sources") or []),
            new_webs,
            today_iso=today_iso,
        )
        rec["web_sources"] = merged_webs
        rec = apply_overrides_to_record(rec, overrides)

        final_webs = rec.get("web_sources") or []
        if final_webs:
            stats["imported_items"] += 1
            stats["imported_links"] += len(final_webs)
            if not was_ok and rec.get("status") == "ok":
                stats["newly_ok_items"] += 1
            if has_bt:
                stats["multi_source_items"] += 1
        updates[iid] = rec

    written = upsert_manifest_records(shards_dir, updates)
    stats["shards_written"] = len(written)
    return stats


def reconcile_manifest_with_catalog(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    *,
    today: _dt.date | None = None,
) -> dict[str, int]:
    """Reconcile existing manifest shards after a Bangumi catalog refresh.

    If a previously unknown/synced item receives an official future release date or
    `未定档` tag in the updated catalog (`is_unaired == True`), migrate it cleanly to
    `status="unaired"` in its target year shard with empty candidates/web_sources.
    """
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    ref_today = today or _dt.date.today()
    checked_at = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    existing = load_all_manifest_records(shards_dir)
    updates: dict[str, dict[str, Any]] = {}
    reconciled_unaired = 0
    for it in catalog:
        cur = existing.get(it.id)
        if cur is None:
            continue
        if is_unaired(it, today=ref_today) and (
            cur.get("status") != "unaired"
            or cur.get("year") != it.year
            or str(cur.get("date") or "") != it.date
            or bool(cur.get("candidates"))
            or bool(cur.get("web_sources"))
        ):
            rec = dict(cur)
            rec["schema_version"] = SCHEMA_VERSION
            rec["title"] = it.title or str(cur.get("title") or "")
            rec["orig"] = it.orig or str(cur.get("orig") or "")
            rec["platform"] = it.platform or str(cur.get("platform") or "")
            rec["year"] = it.year
            rec["date"] = it.date
            rec["nsfw"] = it.nsfw
            rec["status"] = "unaired"
            rec["checked_at"] = checked_at
            rec["candidates"] = []
            rec.pop("web_sources", None)
            notes = list(rec.get("audit_notes") or [])
            if "reconciled_unaired_from_catalog" not in notes:
                notes.append("reconciled_unaired_from_catalog")
            rec["audit_notes"] = notes
            updates[it.id] = rec
            reconciled_unaired += 1

    written = upsert_manifest_records(shards_dir, updates) if updates else []
    return {"reconciled_unaired": reconciled_unaired, "shards_written": len(written)}


def compile_sqlite(manifest_dir: Path, out_db: Path) -> dict[str, Any]:
    """Compile verified v3 multi-kind full-pool manifest shards + `overrides.json` into compact
    read-only SQLite (`dist/anime_pool.db`) with `items`, `candidates` (BT), `web_sources`
    (Bilibili/YouTube), and unified `all_sources` view ready for downstream `优化表` / `moeroku`."""
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    overrides = load_overrides(mdir / "overrides.json")
    all_recs = load_all_manifest_records(shards_dir)

    ordered = sorted(
        (apply_overrides_to_record(r, overrides) for r in all_recs.values()),
        key=lambda r: (parse_bgm_id(str(r.get("id") or "")), str(r.get("id") or "")),
    )

    out_path = Path(out_db)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".anime_pool_", suffix=".db.tmp", dir=str(out_path.parent))
    os.close(fd)
    tmp_path = Path(tmp_name)

    stats = {
        "total_items": 0,
        "ok_items": 0,
        "missing_items": 0,
        "unaired_items": 0,
        "total_candidates": 0,
        "total_web_sources": 0,
        "total_bilibili_sources": 0,
        "total_youtube_sources": 0,
        "items_with_bt": 0,
        "items_with_web": 0,
        "items_with_both": 0,
        "total_episodes": 0,
        "episodes_with_sources": 0,
        "total_episode_sources": 0,
        "bt_candidates_with_files": 0,
        "web_sources_with_ep_map": 0,
    }
    ep_cat_path = find_default_episode_catalog(mdir)
    episodes_catalog: dict[str, list[EpisodeEntry]] = load_episode_catalog(ep_cat_path) if ep_cat_path else {}

    conn = sqlite3.connect(str(tmp_path))
    try:
        conn.execute("PRAGMA journal_mode=OFF")
        conn.execute("PRAGMA synchronous=OFF")
        conn.executescript(
            """
            CREATE TABLE meta_info (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE items (
                id TEXT PRIMARY KEY,
                bgm_id INTEGER NOT NULL,
                title TEXT NOT NULL,
                orig TEXT NOT NULL,
                platform TEXT NOT NULL,
                year INTEGER,
                date TEXT NOT NULL,
                nsfw INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                candidate_count INTEGER NOT NULL DEFAULT 0,
                web_source_count INTEGER NOT NULL DEFAULT 0,
                has_bt INTEGER NOT NULL DEFAULT 0,
                has_bilibili INTEGER NOT NULL DEFAULT 0,
                has_youtube INTEGER NOT NULL DEFAULT 0,
                checked_at TEXT NOT NULL,
                queries_json TEXT NOT NULL,
                audit_notes_json TEXT NOT NULL
            );
            CREATE TABLE candidates (
                item_id TEXT NOT NULL,
                ord INTEGER NOT NULL,
                info_hash TEXT NOT NULL,
                magnet TEXT NOT NULL,
                title TEXT NOT NULL,
                group_name TEXT NOT NULL,
                trackers_json TEXT NOT NULL,
                torrent_url TEXT,
                page_url TEXT,
                published TEXT NOT NULL,
                size_bytes INTEGER NOT NULL DEFAULT 0,
                seeders INTEGER NOT NULL DEFAULT 0,
                leechers INTEGER NOT NULL DEFAULT 0,
                downloads INTEGER NOT NULL DEFAULT 0,
                trusted INTEGER NOT NULL DEFAULT 0,
                is_pack INTEGER NOT NULL DEFAULT 0,
                has_zh INTEGER NOT NULL DEFAULT 0,
                res TEXT NOT NULL DEFAULT '',
                container TEXT NOT NULL DEFAULT '',
                sub_lang TEXT NOT NULL DEFAULT '',
                media TEXT NOT NULL DEFAULT '',
                ep TEXT NOT NULL DEFAULT '',
                relevance REAL NOT NULL DEFAULT 0.0,
                boxset_proof TEXT,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                PRIMARY KEY (item_id, info_hash)
            );
            CREATE TABLE web_sources (
                item_id TEXT NOT NULL,
                ord INTEGER NOT NULL,
                source_key TEXT NOT NULL,
                platform TEXT NOT NULL,
                kind TEXT NOT NULL,
                source_tier TEXT NOT NULL,
                access_tier TEXT NOT NULL,
                stage TEXT NOT NULL,
                url TEXT NOT NULL,
                segments_json TEXT NOT NULL,
                title TEXT NOT NULL,
                channel TEXT NOT NULL,
                matched_eps INTEGER NOT NULL DEFAULT 0,
                expected_eps INTEGER NOT NULL DEFAULT 0,
                quality_height INTEGER,
                audio_lang TEXT NOT NULL DEFAULT '',
                region_json TEXT,
                ttl_class TEXT NOT NULL DEFAULT '',
                score REAL NOT NULL DEFAULT 0.0,
                first_seen TEXT NOT NULL,
                last_seen TEXT NOT NULL,
                PRIMARY KEY (item_id, platform, source_key)
            );
            CREATE INDEX idx_items_status ON items(status);
            CREATE INDEX idx_items_year ON items(year);
            CREATE INDEX idx_candidates_item_ord ON candidates(item_id, ord);
            CREATE INDEX idx_candidates_info_hash ON candidates(info_hash);
            CREATE INDEX idx_candidates_seeders ON candidates(item_id, is_pack DESC, seeders DESC);
            CREATE INDEX idx_web_sources_item_ord ON web_sources(item_id, ord);
            CREATE INDEX idx_web_sources_platform_access ON web_sources(platform, access_tier);
            CREATE TABLE episodes (
                item_id TEXT NOT NULL,
                ep_key TEXT NOT NULL,
                bgm_ep_id INTEGER,
                ep_type INTEGER NOT NULL DEFAULT 0,
                sort REAL NOT NULL DEFAULT 0.0,
                title TEXT NOT NULL DEFAULT '',
                orig_title TEXT NOT NULL DEFAULT '',
                airdate TEXT NOT NULL DEFAULT '',
                duration_sec INTEGER,
                source_count INTEGER NOT NULL DEFAULT 0,
                has_bt INTEGER NOT NULL DEFAULT 0,
                has_bili INTEGER NOT NULL DEFAULT 0,
                has_yt INTEGER NOT NULL DEFAULT 0,
                has_free_web INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (item_id, ep_key)
            );
            CREATE TABLE episode_sources (
                item_id TEXT NOT NULL,
                ep_key TEXT NOT NULL,
                ord INTEGER NOT NULL,
                platform TEXT NOT NULL,
                kind TEXT NOT NULL,
                source_key TEXT NOT NULL,
                access_tier TEXT NOT NULL,
                url TEXT NOT NULL,
                info_hash TEXT NOT NULL DEFAULT '',
                file_index INTEGER,
                file_path TEXT NOT NULL DEFAULT '',
                size_bytes INTEGER NOT NULL DEFAULT 0,
                ranges_json TEXT,
                res TEXT NOT NULL DEFAULT '',
                has_zh INTEGER NOT NULL DEFAULT 0,
                seeders INTEGER NOT NULL DEFAULT 0,
                channel TEXT NOT NULL DEFAULT '',
                explicit INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY (item_id, ep_key, platform, source_key, ord)
            );
            CREATE INDEX idx_episodes_item ON episodes(item_id, ep_type, sort);
            CREATE INDEX idx_ep_sources_lookup ON episode_sources(item_id, ep_key, ord);
            CREATE INDEX idx_ep_sources_platform ON episode_sources(platform, access_tier);
            CREATE VIEW all_sources AS
            SELECT
                item_id,
                'bt' AS platform,
                CASE WHEN is_pack = 1 THEN 'bt_pack' ELSE 'bt_single' END AS kind,
                info_hash AS source_key,
                magnet AS url,
                title,
                group_name AS channel,
                'free_public' AS access_tier,
                seeders AS metric_primary,
                size_bytes,
                has_zh,
                res,
                NULL AS segments_json,
                first_seen,
                last_seen
            FROM candidates
            UNION ALL
            SELECT
                item_id,
                platform,
                kind,
                source_key,
                url,
                title,
                channel,
                access_tier,
                CAST(score AS INTEGER) AS metric_primary,
                0 AS size_bytes,
                CASE WHEN audio_lang LIKE 'zh%' THEN 1 ELSE 0 END AS has_zh,
                CASE WHEN quality_height IS NOT NULL THEN quality_height || 'p' ELSE '' END AS res,
                segments_json,
                first_seen,
                last_seen
            FROM web_sources;
            """
        )

        item_rows: list[tuple[Any, ...]] = []
        cand_rows: list[tuple[Any, ...]] = []
        web_rows: list[tuple[Any, ...]] = []
        episode_rows: list[tuple[Any, ...]] = []
        ep_source_rows: list[tuple[Any, ...]] = []
        for rec in ordered:
            iid = str(rec.get("id") or "")
            status = str(rec.get("status") or "missing")
            cands = list(rec.get("candidates") or [])
            webs = list(rec.get("web_sources") or [])
            has_bt = 1 if cands else 0
            has_bili = 1 if any(str(w.get("platform") or "") == "bilibili" for w in webs) else 0
            has_yt = 1 if any(str(w.get("platform") or "") == "youtube" for w in webs) else 0

            stats["total_items"] += 1
            if status == "ok":
                stats["ok_items"] += 1
            elif status == "unaired":
                stats["unaired_items"] += 1
            else:
                stats["missing_items"] += 1
            if has_bt:
                stats["items_with_bt"] += 1
            if webs:
                stats["items_with_web"] += 1
            if has_bt and webs:
                stats["items_with_both"] += 1

            item_rows.append(
                (
                    iid,
                    parse_bgm_id(iid),
                    str(rec.get("title") or ""),
                    str(rec.get("orig") or ""),
                    str(rec.get("platform") or ""),
                    rec.get("year") if isinstance(rec.get("year"), int) else None,
                    str(rec.get("date") or ""),
                    1 if rec.get("nsfw") else 0,
                    status,
                    len(cands),
                    len(webs),
                    has_bt,
                    has_bili,
                    has_yt,
                    str(rec.get("checked_at") or ""),
                    json.dumps(rec.get("queries") or {}, ensure_ascii=False, separators=(",", ":")),
                    json.dumps(rec.get("audit_notes") or [], ensure_ascii=False, separators=(",", ":")),
                )
            )

            for ord_idx, c in enumerate(cands):
                stats["total_candidates"] += 1
                m = c.get("meta") if isinstance(c.get("meta"), dict) else {}
                ih_l = str(c.get("info_hash") or "").lower()
                cand_rows.append(
                    (
                        iid,
                        ord_idx,
                        ih_l,
                        f"magnet:?xt=urn:btih:{ih_l}",
                        str(c.get("title") or ""),
                        str(c.get("group") or ""),
                        json.dumps(c.get("trackers") or [], ensure_ascii=False, separators=(",", ":")),
                        c.get("torrent_url"),
                        c.get("page_url"),
                        str(c.get("published") or ""),
                        int(c.get("size_bytes") or 0),
                        int(c.get("seeders") or 0),
                        int(c.get("leechers") or 0),
                        int(c.get("downloads") or 0),
                        1 if c.get("trusted") else 0,
                        1 if m.get("is_pack") else 0,
                        1 if m.get("has_zh") else 0,
                        str(m.get("res") or ""),
                        str(m.get("container") or ""),
                        str(m.get("sub_lang") or ""),
                        str(m.get("media") or ""),
                        str(m.get("ep") or ""),
                        float(c.get("relevance") or 0.0),
                        c.get("boxset_proof") or None,
                        str(c.get("first_seen") or ""),
                        str(c.get("last_seen") or ""),
                    )
                )

            for w_idx, w in enumerate(webs):
                stats["total_web_sources"] += 1
                wplat = str(w.get("platform") or "")
                if wplat == "bilibili":
                    stats["total_bilibili_sources"] += 1
                elif wplat == "youtube":
                    stats["total_youtube_sources"] += 1
                eps = w.get("eps") if isinstance(w.get("eps"), list) and len(w.get("eps")) == 2 else [0, 0]
                web_rows.append(
                    (
                        iid,
                        w_idx,
                        str(w.get("source_key") or ""),
                        wplat,
                        str(w.get("kind") or ""),
                        str(w.get("source_tier") or ""),
                        str(w.get("access_tier") or ""),
                        str(w.get("stage") or ""),
                        str(w.get("url") or ""),
                        json.dumps(w.get("segments") or [], ensure_ascii=False, separators=(",", ":")),
                        str(w.get("title") or ""),
                        str(w.get("channel") or ""),
                        int(eps[0] or 0),
                        int(eps[1] or 0),
                        int(w["height"]) if isinstance(w.get("height"), int) else None,
                        str(w.get("audio_lang") or ""),
                        json.dumps(w["region"], ensure_ascii=False, separators=(",", ":")) if w.get("region") is not None else None,
                        str(w.get("ttl") or ""),
                        float(w.get("score") or 0.0),
                        str(w.get("first_seen") or ""),
                        str(w.get("last_seen") or ""),
                    )
                )

            # Schema v4: Flatten explicit per-episode BT files + Web ep_map into `episodes` & `episode_sources`
            cat_eps_list = episodes_catalog.get(iid) or []
            ep_meta_by_key: dict[str, EpisodeEntry] = {e.key: e for e in cat_eps_list}
            ep_buckets: dict[str, list[dict[str, Any]]] = {}

            if status == "ok":
                for c in cands:
                    c_files = c.get("files") if isinstance(c.get("files"), list) else []
                    if not c_files:
                        continue
                    stats["bt_candidates_with_files"] += 1
                    m = c.get("meta") if isinstance(c.get("meta"), dict) else {}
                    ih_l = str(c.get("info_hash") or "").lower()
                    mag = f"magnet:?xt=urn:btih:{ih_l}"
                    res_s = str(m.get("res") or "")
                    zh_i = 1 if m.get("has_zh") else 0
                    seeds_i = int(c.get("seeders") or 0)
                    grp_s = str(c.get("group") or "")
                    for fe in c_files:
                        if not (isinstance(fe, list) and len(fe) == 4):
                            continue
                        ek, f_idx, f_path, f_sz = str(fe[0]), int(fe[1]), str(fe[2]), int(fe[3])
                        ep_buckets.setdefault(ek, []).append({
                            "platform": "bt",
                            "kind": "bt_file",
                            "source_key": ih_l,
                            "access_tier": "free_public",
                            "url": mag,
                            "info_hash": ih_l,
                            "file_index": f_idx,
                            "file_path": f_path,
                            "size_bytes": f_sz,
                            "ranges_json": None,
                            "res": res_s,
                            "has_zh": zh_i,
                            "seeders": seeds_i,
                            "channel": grp_s,
                            "explicit": 1,
                            "_sort": (2, -seeds_i, -zh_i, ih_l, f_idx),
                        })

                for w in webs:
                    wplat = str(w.get("platform") or "")
                    wkind = str(w.get("kind") or "")
                    skey = str(w.get("source_key") or "")
                    ch_s = str(w.get("channel") or "")
                    res_s = f"{w['height']}p" if isinstance(w.get("height"), int) else ""
                    zh_i = 1 if str(w.get("audio_lang") or "").startswith("zh") else 0
                    w_score = float(w.get("score") or 0.0)
                    em = w.get("ep_map") if isinstance(w.get("ep_map"), dict) and w["ep_map"] else None
                    ep_kind = "bili_pgc_ep" if wkind == "bili_pgc" else ("bili_ugc_ep" if wplat == "bilibili" else "yt_ep")

                    if em:
                        stats["web_sources_with_ep_map"] += 1
                        for ek, eobj in em.items():
                            if not isinstance(eobj, dict):
                                continue
                            acc = str(eobj.get("access_tier") or w.get("access_tier") or "free_public")
                            tier_rank = 0 if acc == "free_public" else (1 if acc == "free_geo_restricted" else (3 if acc == "vip_pgc" else 4))
                            ep_buckets.setdefault(str(ek), []).append({
                                "platform": wplat,
                                "kind": ep_kind,
                                "source_key": skey,
                                "access_tier": acc,
                                "url": str(eobj.get("url") or w.get("url") or ""),
                                "info_hash": "",
                                "file_index": None,
                                "file_path": "",
                                "size_bytes": 0,
                                "ranges_json": json.dumps(eobj.get("ranges") or [[0, 0]], separators=(",", ":")),
                                "res": res_s,
                                "has_zh": zh_i,
                                "seeders": 0,
                                "channel": ch_s,
                                "explicit": 1,
                                "_sort": (tier_rank, -w_score, wplat, skey, 0),
                            })
                    else:
                        # Graceful single-episode/movie fallback (`explicit=0`) until `ep_map` backfill completes
                        segs = w.get("segments") or []
                        main_cnt = sum(1 for e in cat_eps_list if e.ep_type == 0)
                        if wkind in ("bili_ugc_single", "yt_video") and len(segs) == 1 and (rec.get("platform") == "剧场版" or main_cnt <= 1):
                            acc = str(w.get("access_tier") or "free_public")
                            tier_rank = 0 if acc == "free_public" else (1 if acc == "free_geo_restricted" else 3)
                            ep_buckets.setdefault("1", []).append({
                                "platform": wplat,
                                "kind": ep_kind,
                                "source_key": skey,
                                "access_tier": acc,
                                "url": str(segs[0][0]),
                                "info_hash": "",
                                "file_index": None,
                                "file_path": "",
                                "size_bytes": 0,
                                "ranges_json": json.dumps(segs[0][1], separators=(",", ":")),
                                "res": res_s,
                                "has_zh": zh_i,
                                "seeders": 0,
                                "channel": ch_s,
                                "explicit": 0,
                                "_sort": (tier_rank + 1, -w_score, wplat, skey, 0),
                            })

            all_ep_keys = sorted(set(ep_meta_by_key.keys()) | set(ep_buckets.keys()), key=ep_key_sort_tuple)
            for ek in all_ep_keys:
                e_meta = ep_meta_by_key.get(ek)
                srcs = sorted(ep_buckets.get(ek) or [], key=lambda x: x["_sort"])
                stats["total_episodes"] += 1
                if srcs:
                    stats["episodes_with_sources"] += 1
                has_ep_bt = 1 if any(s["platform"] == "bt" for s in srcs) else 0
                has_ep_bili = 1 if any(s["platform"] == "bilibili" for s in srcs) else 0
                has_ep_yt = 1 if any(s["platform"] == "youtube" for s in srcs) else 0
                has_ep_free_web = 1 if any(
                    s["platform"] in ("bilibili", "youtube") and s["access_tier"] in ("free_public", "free_geo_restricted")
                    for s in srcs
                ) else 0

                if e_meta is not None:
                    ep_id_v, ep_type_v, sort_v = e_meta.ep_id, e_meta.ep_type, e_meta.sort
                    ep_title, ep_orig, ep_date, ep_dur = e_meta.title, e_meta.orig_title, e_meta.airdate, e_meta.duration_sec
                else:
                    ep_id_v = None
                    ep_type_v = 1 if ek.startswith("sp:") else 0
                    sort_v = ep_key_sort_tuple(ek)[1]
                    ep_title, ep_orig, ep_date, ep_dur = "", "", "", None

                episode_rows.append((
                    iid, ek, ep_id_v, ep_type_v, sort_v, ep_title, ep_orig, ep_date, ep_dur,
                    len(srcs), has_ep_bt, has_ep_bili, has_ep_yt, has_ep_free_web,
                ))
                for s_ord, s in enumerate(srcs):
                    stats["total_episode_sources"] += 1
                    ep_source_rows.append((
                        iid, ek, s_ord, s["platform"], s["kind"], s["source_key"], s["access_tier"],
                        s["url"], s["info_hash"], s["file_index"], s["file_path"], s["size_bytes"],
                        s["ranges_json"], s["res"], s["has_zh"], s["seeders"], s["channel"], s["explicit"],
                    ))

        conn.executemany(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            item_rows,
        )
        conn.executemany(
            "INSERT INTO candidates VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            cand_rows,
        )
        conn.executemany(
            "INSERT INTO web_sources VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            web_rows,
        )
        conn.executemany(
            "INSERT INTO episodes VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            episode_rows,
        )
        conn.executemany(
            "INSERT INTO episode_sources VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            ep_source_rows,
        )
        compiled_at = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        meta_pairs = [
            ("schema_version", str(SCHEMA_VERSION)),
            ("compiled_at", compiled_at),
            ("default_trackers_json", json.dumps(list(DEFAULT_TRACKERS), separators=(",", ":"))),
            *[(k, str(v)) for k, v in stats.items()],
        ]
        conn.executemany("INSERT INTO meta_info VALUES (?, ?)", meta_pairs)
        conn.commit()
        conn.execute("VACUUM")
        conn.execute("PRAGMA journal_mode=DELETE")
        conn.close()
        os.replace(tmp_path, out_path)
    finally:
        try:
            conn.close()
        except Exception:
            pass
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass

    return {**stats, "out_db": str(out_path), "size_bytes": out_path.stat().st_size}
