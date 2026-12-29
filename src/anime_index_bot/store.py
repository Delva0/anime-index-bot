"""Deterministic sharded JSONL full-pool store (Schema v2), `overrides.json` engine (pins & blacklists),
monotonic matrix shard merger, and compact read-only SQLite release compiler (`dist/anime_pool.db`).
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
from .catalog import parse_bgm_id, shard_name_for_item
from .rules import (
    DEFAULT_MAX_CANDIDATES,
    DEFAULT_TRACKERS,
    merge_candidate_lists,
    normalize_info_hash,
    select_full_pool_candidates,
)


@dataclass
class Overrides:
    pins: dict[str, list[dict[str, Any]]] = field(default_factory=dict)
    blacklist_hashes: set[str] = field(default_factory=set)
    blacklist_by_item: dict[str, set[str]] = field(default_factory=dict)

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

    return Overrides(pins=pins_out, blacklist_hashes=bl_global, blacklist_by_item=bl_item)


def apply_overrides_to_record(
    record: dict[str, Any],
    overrides: Overrides,
    *,
    max_candidates: int = DEFAULT_MAX_CANDIDATES,
) -> dict[str, Any]:
    """Apply blacklists and manual pinned candidate overrides cleanly to one v2 full-pool record."""
    rec = dict(record)
    iid = str(rec.get("id") or "")
    today_iso = str(rec.get("checked_at") or "")[:10] or _dt.date.today().isoformat()
    cands = [dict(c) for c in (rec.get("candidates") or []) if isinstance(c, dict)]

    # 1. Remove any blacklisted hashes
    filtered = [c for c in cands if not overrides.is_blacklisted(iid, str(c.get("info_hash") or ""))]

    # 2. Merge any pinned overrides (lightweight or full candidate dicts)
    pin_entries = overrides.pins.get(iid) or []
    pinned_list: list[dict[str, Any]] = []
    for pe in pin_entries:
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
        pinned_list.append(p_copy)

    if pinned_list:
        filtered = merge_candidate_lists(filtered, pinned_list, today_iso=today_iso)

    filtered = select_full_pool_candidates(filtered, max_candidates=max_candidates)
    rec["candidates"] = filtered

    if rec.get("status") != "unaired":
        if filtered:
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
    """Deterministically merge shard outputs from parallel matrix runners with monotonic `info_hash` union."""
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
                if out_rec.get("status") != "unaired":
                    u_cands = merge_candidate_lists(
                        list(older.get("candidates") or []),
                        list(newer.get("candidates") or []),
                        today_iso=str(out_rec.get("checked_at") or "")[:10],
                    )
                    u_cands = select_full_pool_candidates(u_cands, max_candidates=max_candidates)
                    out_rec["candidates"] = u_cands
                    out_rec["status"] = "ok" if u_cands else "missing"
                merged[iid] = out_rec

    upsert_manifest_records(target_shards_dir, merged)
    return len(merged)


def compile_sqlite(manifest_dir: Path, out_db: Path) -> dict[str, Any]:
    """Compile verified v2 full-pool manifest shards + `overrides.json` into compact read-only SQLite
    (`dist/anime_pool.db`) ready for downstream local optimization (`优化表`)."""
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
    }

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
            CREATE INDEX idx_items_status ON items(status);
            CREATE INDEX idx_items_year ON items(year);
            CREATE INDEX idx_candidates_item_ord ON candidates(item_id, ord);
            CREATE INDEX idx_candidates_info_hash ON candidates(info_hash);
            CREATE INDEX idx_candidates_seeders ON candidates(item_id, is_pack DESC, seeders DESC);
            """
        )

        item_rows: list[tuple[Any, ...]] = []
        cand_rows: list[tuple[Any, ...]] = []
        for rec in ordered:
            iid = str(rec.get("id") or "")
            status = str(rec.get("status") or "missing")
            cands = list(rec.get("candidates") or [])
            stats["total_items"] += 1
            if status == "ok":
                stats["ok_items"] += 1
            elif status == "unaired":
                stats["unaired_items"] += 1
            else:
                stats["missing_items"] += 1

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

        conn.executemany(
            "INSERT INTO items VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            item_rows,
        )
        conn.executemany(
            "INSERT INTO candidates VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            cand_rows,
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
