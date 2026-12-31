"""Schema v4 episode-level resolvers:
  1. `resolve_bt_episode_files`: Downloads `.torrent` metainfo (cryptographically SHA1-verified),
     maps video files -> `files: [[ep_key, file_index, path_in_bt, size_bytes], ...]`.
  2. `resolve_bilibili_pgc_episodes`: Expands Bilibili PGC `ssXXXX` seasons via domestic direct
     `pgc/view/web/season` -> explicit per-episode `ep_map` (`epXXXX` URL + per-ep `access_tier`).
  3. `resolve_bilibili_ugc_episodes`: Expands legacy Bilibili UGC multi-P/single BVs missing `ep_map`
     via `x/web-interface/view` -> explicit per-episode `ep_map` (preserving trimmed `ranges`).
  4. `resolve_youtube_episodes`: Batches YouTube Data API v3 `videos.list` (50 IDs = 1 quota unit)
     for YT playlists/videos missing `ep_map` -> explicit per-episode `ep_map`.

All resolvers are idempotent, resumable, monotonic, rate-limited, and shardable for CI/oldpc.
"""

from __future__ import annotations

import asyncio
import datetime as _dt
import re
import time
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx

from . import SCHEMA_VERSION
from .bencode import verify_torrent_bytes
from .catalog import CatalogItem, is_item_nsfw, partition_shard
from .episodes import (
    VALID_EP_KEY_RE,
    EpisodeEntry,
    _extract_title_ignore_nums,
    extract_episode_key,
    map_torrent_files_to_episodes,
)
from .store import load_all_manifest_records, upsert_manifest_records
from .trackers import TrackerRateLimiter, build_http_clients, fetch_torrent_bytes
from .web_sync import (
    DECOY_SP_PART_RE,
    NON_EP_ITEM_RE,
    _BiliDirectClient,
    _YouTubeV3Client,
)

_NYAA_VIEW_RE = re.compile(r"^(https://(?:sukebei\.)?nyaa\.si)/view/(\d+)$", re.I)
_BILI_SS_RE = re.compile(r"(?:bili_pgc(?:_hktw)?:ss|/bangumi/play/ss)(\d+)", re.I)
_BILI_BV_RE = re.compile(r"\b(BV[0-9A-Za-z]{10})\b")
_YT_VID_RE = re.compile(r"(?:youtube\.com/watch\?(?:[^#]*&)?v=|youtu\.be/)([A-Za-z0-9_-]{11})")


def derive_torrent_url(cand: dict[str, Any]) -> tuple[str | None, str | None]:
    """Return `(torrent_url, page_url)`, deriving Nyaa/Sukebei `.torrent` URL from `page_url` when absent."""
    turl = str(cand.get("torrent_url") or "").strip() or None
    purl = str(cand.get("page_url") or "").strip() or None
    if not turl and purl:
        m = _NYAA_VIEW_RE.match(purl)
        if m:
            turl = f"{m.group(1)}/download/{m.group(2)}.torrent"
    return turl, purl


def _is_sukebei_url(url: str | None) -> bool:
    if not url:
        return False
    host = (urlparse(url).hostname or "").lower()
    return host == "sukebei.nyaa.si"


def _select_bt_candidates_to_resolve(
    cands: list[dict[str, Any]],
    *,
    top_k: int = 5,
    exclude_sukebei: bool = False,
    only_sukebei: bool = False,
    force: bool = False,
) -> list[int]:
    """Choose candidate indices (packs first, then distinct singles) needing `.torrent` file resolution."""
    chosen: list[int] = []
    seen_ep_singles: set[str] = set()
    resolved_packs = 0

    for idx, c in enumerate(cands):
        if not isinstance(c, dict):
            continue
        is_pack = bool((c.get("meta") or {}).get("is_pack"))
        has_files = isinstance(c.get("files"), list) and len(c["files"]) > 0
        if has_files and not force:
            if is_pack:
                resolved_packs += 1
            continue
        if not force and c.get("files_status") in ("unavailable", "unmappable"):
            continue

        turl, purl = derive_torrent_url(c)
        if not turl and not purl:
            continue
        is_sk = _is_sukebei_url(turl) or _is_sukebei_url(purl)
        if exclude_sukebei and is_sk:
            continue
        if only_sukebei and not is_sk:
            continue

        if is_pack:
            if resolved_packs + len(chosen) < top_k:
                chosen.append(idx)
        else:
            ep_tag = str((c.get("meta") or {}).get("ep") or "")
            if ep_tag and ep_tag in seen_ep_singles:
                continue
            if len(chosen) < top_k:
                chosen.append(idx)
                if ep_tag:
                    seen_ep_singles.add(ep_tag)
        if len(chosen) >= top_k:
            break
    return chosen


async def resolve_bt_episode_files_async(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    episodes_by_item: dict[str, list[EpisodeEntry]],
    *,
    out_shards_dir: Path | None = None,
    ids: list[str] | None = None,
    years: list[int] | None = None,
    shard: str | None = None,
    nsfw_only: bool = False,
    exclude_sukebei: bool = False,
    only_sukebei: bool = False,
    top_k: int = 5,
    concurrency: int = 4,
    proxy_url: str | None = None,
    max_minutes: float | None = None,
    limit: int | None = None,
    force: bool = False,
) -> dict[str, Any]:
    """Download `.torrent` metainfo for top-K BT candidates per item and populate `cand["files"]`."""
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    target_out = out_shards_dir or shards_dir
    today_iso = _dt.date.today().isoformat()

    cat_by_id = {it.id: it for it in catalog}
    existing = load_all_manifest_records(shards_dir)

    # Filter target items
    selected: list[CatalogItem] = []
    if ids:
        id_set = set(ids)
        selected = [it for it in catalog if it.id in id_set]
    else:
        want_years = set(years) if years else None
        for it in catalog:
            rec = existing.get(it.id)
            if rec is None or rec.get("status") != "ok" or not rec.get("candidates"):
                continue
            if want_years and it.year not in want_years:
                continue
            if nsfw_only and not is_item_nsfw(it):
                continue
            selected.append(it)

    if shard:
        selected = partition_shard(selected, shard)
    if limit is not None and limit >= 0:
        selected = selected[:limit]

    stats: dict[str, Any] = {
        "targets_considered": len(selected),
        "items_updated": 0,
        "torrents_attempted": 0,
        "torrents_resolved": 0,
        "torrents_failed": 0,
        "files_mapped": 0,
        "stopped_by_budget": False,
    }

    t0 = time.monotonic()
    deadline = (t0 + max_minutes * 60.0) if (max_minutes and max_minutes > 0) else None
    limiter = TrackerRateLimiter(enabled=True)
    clients = build_http_clients(proxy_url)
    sem = asyncio.Semaphore(max(1, min(12, concurrency)))
    pending_updates: dict[str, dict[str, Any]] = {}

    async def _resolve_one_item(it: CatalogItem) -> tuple[str, dict[str, Any]] | None:
        if deadline is not None and time.monotonic() >= deadline:
            stats["stopped_by_budget"] = True
            return None
        rec = existing.get(it.id)
        if not rec or not rec.get("candidates"):
            return None
        cands = [dict(c) for c in rec["candidates"]]
        idxs = _select_bt_candidates_to_resolve(
            cands,
            top_k=top_k,
            exclude_sukebei=exclude_sukebei,
            only_sukebei=only_sukebei,
            force=force,
        )
        if not idxs:
            return None

        eps = episodes_by_item.get(it.id)
        changed = False
        async with sem:
            for c_idx in idxs:
                if deadline is not None and time.monotonic() >= deadline:
                    stats["stopped_by_budget"] = True
                    break
                c = cands[c_idx]
                ih = str(c.get("info_hash") or "").lower()
                turl, purl = derive_torrent_url(c)
                stats["torrents_attempted"] += 1
                raw, resolved_turl, err = await fetch_torrent_bytes(
                    clients,
                    torrent_url=turl,
                    page_url=purl,
                    timeout_s=12.0,
                    rate_limiter=limiter,
                )
                if not raw:
                    stats["torrents_failed"] += 1
                    if err in ("http_404", "http_410", "no_torrent_link"):
                        c["files_status"] = "unavailable"
                        changed = True
                    continue
                tc = verify_torrent_bytes(raw, expected_info_hash=ih)
                if not tc.passed:
                    stats["torrents_failed"] += 1
                    c["files_status"] = "unmappable"
                    changed = True
                    continue
                mapped = map_torrent_files_to_episodes(
                    tc,
                    item=it,
                    episodes=eps,
                    candidate_title=str(c.get("title") or ""),
                )
                if mapped:
                    c["files"] = mapped
                    c["files_checked_at"] = today_iso
                    c.pop("files_status", None)
                    if resolved_turl and not c.get("torrent_url"):
                        c["torrent_url"] = resolved_turl
                    stats["torrents_resolved"] += 1
                    stats["files_mapped"] += len(mapped)
                    changed = True
                else:
                    c["files_status"] = "unmappable"
                    changed = True

        if not changed:
            return None
        new_rec = dict(rec)
        new_rec["schema_version"] = SCHEMA_VERSION
        new_rec["candidates"] = cands
        return it.id, new_rec

    try:
        batch_size = max(8, concurrency * 4)
        for i in range(0, len(selected), batch_size):
            if deadline is not None and time.monotonic() >= deadline:
                stats["stopped_by_budget"] = True
                break
            chunk = selected[i : i + batch_size]
            results = await asyncio.gather(*(_resolve_one_item(it) for it in chunk))
            for res in results:
                if res is not None:
                    iid, rec = res
                    pending_updates[iid] = rec
                    stats["items_updated"] += 1
            if len(pending_updates) >= 40:
                upsert_manifest_records(target_out, pending_updates)
                pending_updates.clear()
        if pending_updates:
            upsert_manifest_records(target_out, pending_updates)
            pending_updates.clear()
    finally:
        for cli in clients:
            await cli.aclose()

    stats["elapsed_s"] = round(time.monotonic() - t0, 1)
    return stats


_BILI_PGC_MOVIE_PREF_RE = re.compile(r"(?:日配|日语|日語|原声|原聲|正片|全集|完整版|剧场版|劇場版|电影|電影|OVA|OAD)", re.I)
_BILI_PGC_MOVIE_DUB_RE = re.compile(r"(?:中配|国语|國語|粤语|粵語|普通话|台配)", re.I)


def parse_bili_pgc_season_ep_map(
    result: dict[str, Any],
    *,
    is_hktw: bool = False,
    title_ignore_nums: set[str] | None = None,
) -> dict[str, dict[str, Any]]:
    """Parse `api.bilibili.com/pgc/view/web/season` `result` -> compact Schema v4 `ep_map`."""
    eps = result.get("episodes") or []
    if not isinstance(eps, list) or not eps:
        return {}
    non_pv_eps = [
        ep
        for ep in eps
        if isinstance(ep, dict)
        and int(ep.get("id") or 0) > 0
        and not any(bad in str(ep.get("badge") or "") for bad in ("预告", "PV", "先导"))
    ]
    if not non_pv_eps:
        return {}
    is_single = len(non_pv_eps) == 1
    ep_map: dict[str, dict[str, Any]] = {}

    def _make_entry(ep: dict[str, Any]) -> dict[str, Any]:
        ep_id = int(ep.get("id") or 0)
        badge = str(ep.get("badge") or "").strip()
        raw_dur = int(ep.get("duration") or 0)
        dur_sec = (raw_dur // 1000) if raw_dur > 10000 else raw_dur
        dur_sec = max(0, dur_sec)
        st_code = int(ep.get("status") or 0)
        is_vip = (st_code in (13, 6, 7)) or ("会员" in badge and "限免" not in badge) or ("付费" in badge)
        if is_vip:
            acc = "vip_pgc"
        elif is_hktw:
            acc = "free_geo_restricted"
        else:
            acc = "free_public"
        return {
            "url": f"https://www.bilibili.com/bangumi/play/ep{ep_id}",
            "ranges": [[0, dur_sec]],
            "access_tier": acc,
        }

    for ep in non_pv_eps:
        ep_title = str(ep.get("title") or "").strip()
        long_title = str(ep.get("long_title") or "").strip()
        ep_key = (
            extract_episode_key(ep_title, is_movie_or_single=is_single, title_ignore_nums=title_ignore_nums)
            or extract_episode_key(long_title, is_movie_or_single=is_single, title_ignore_nums=title_ignore_nums)
        )
        if not ep_key or not VALID_EP_KEY_RE.match(ep_key):
            continue
        ep_map[ep_key] = _make_entry(ep)

    # Fallback for PGC movies / OVAs that offer multiple audio-dub tracks (`日配`/`中配`/`正片`)
    if not ep_map and len(non_pv_eps) <= 4:
        preferred = [
            ep for ep in non_pv_eps
            if _BILI_PGC_MOVIE_PREF_RE.search(f"{ep.get('title') or ''} {ep.get('long_title') or ''}")
        ]
        dubbed = [
            ep for ep in non_pv_eps
            if _BILI_PGC_MOVIE_DUB_RE.search(f"{ep.get('title') or ''} {ep.get('long_title') or ''}")
        ]
        chosen = preferred[0] if preferred else (dubbed[0] if dubbed else (non_pv_eps[0] if is_single else None))
        if chosen is not None:
            ep_map["1"] = _make_entry(chosen)

    return ep_map


def resolve_bilibili_pgc_episodes(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    *,
    out_shards_dir: Path | None = None,
    cred_path: Path | None = None,
    years: list[int] | None = None,
    limit: int = 0,
    refresh_recent: bool = True,
    force: bool = False,
    bili_client: Any | None = None,
) -> dict[str, Any]:
    """Expand Bilibili `bili_pgc` season URLs (`ssXXXX`) into exact per-episode `ep_map` (`epXXXX`)."""
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    target_out = out_shards_dir or shards_dir
    cur_year = _dt.date.today().year
    want_years = set(years) if years else None

    cat_by_id = {it.id: it for it in catalog}
    existing = load_all_manifest_records(shards_dir)

    bili = bili_client if bili_client is not None else _BiliDirectClient(cred_path=cred_path)
    owns_client = bili_client is None
    stats: dict[str, Any] = {
        "seasons_attempted": 0,
        "seasons_resolved": 0,
        "episodes_mapped": 0,
        "items_updated": 0,
        "breaker_tripped": False,
        "breaker_reason": "",
    }
    updates: dict[str, dict[str, Any]] = {}

    try:
        for iid, rec in sorted(existing.items()):
            if bili.breaker_tripped:
                break
            if rec.get("status") != "ok":
                continue
            cat_it = cat_by_id.get(iid)
            if want_years and (cat_it is None or cat_it.year not in want_years):
                continue
            webs = list(rec.get("web_sources") or ())
            if not webs:
                continue

            item_changed = False
            new_webs: list[dict[str, Any]] = []
            ignore_nums = _extract_title_ignore_nums((cat_it.title, cat_it.orig, *cat_it.aliases)) if cat_it else set()
            is_recent = bool(cat_it and cat_it.year and cat_it.year >= cur_year - 1)

            for ws in webs:
                ws_copy = dict(ws)
                if ws_copy.get("platform") == "bilibili" and ws_copy.get("kind") == "bili_pgc":
                    has_ep_map = isinstance(ws_copy.get("ep_map"), dict) and len(ws_copy["ep_map"]) > 0
                    already_unavail = ws_copy.get("ep_map_status") in ("unavailable", "unmappable")
                    need = force or ((not has_ep_map) and (not already_unavail)) or (refresh_recent and is_recent)
                    if need and not bili.breaker_tripped:
                        if limit > 0 and stats["seasons_attempted"] >= limit:
                            new_webs.append(ws_copy)
                            continue
                        m_ss = _BILI_SS_RE.search(str(ws_copy.get("source_key") or "") + " " + str(ws_copy.get("url") or ""))
                        if m_ss:
                            ss = int(m_ss.group(1))
                            stats["seasons_attempted"] += 1
                            res_data = bili.pgc_season_info(ss)
                            if not bili.breaker_tripped:
                                if res_data:
                                    is_hktw = "hktw" in str(ws_copy.get("source_key") or "").lower()
                                    em = parse_bili_pgc_season_ep_map(res_data, is_hktw=is_hktw, title_ignore_nums=ignore_nums)
                                    if em:
                                        if em != ws_copy.get("ep_map") or ws_copy.get("ep_map_status"):
                                            ws_copy["ep_map"] = em
                                            ws_copy.pop("ep_map_status", None)
                                            stats["seasons_resolved"] += 1
                                            stats["episodes_mapped"] += len(em)
                                            item_changed = True
                                    elif not has_ep_map and ws_copy.get("ep_map_status") != "unmappable":
                                        ws_copy["ep_map_status"] = "unmappable"
                                        item_changed = True
                                elif not has_ep_map and ws_copy.get("ep_map_status") != "unavailable":
                                    ws_copy["ep_map_status"] = "unavailable"
                                    item_changed = True
                new_webs.append(ws_copy)

            if item_changed:
                new_rec = dict(rec)
                new_rec["schema_version"] = SCHEMA_VERSION
                new_rec["web_sources"] = new_webs
                updates[iid] = new_rec
                stats["items_updated"] += 1
                if len(updates) >= 40:
                    upsert_manifest_records(target_out, updates)
                    updates.clear()
            if limit > 0 and stats["seasons_attempted"] >= limit:
                break

        if updates:
            upsert_manifest_records(target_out, updates)
            updates.clear()
    finally:
        stats["breaker_tripped"] = bili.breaker_tripped
        stats["breaker_reason"] = bili.breaker_reason
        if owns_client:
            bili.close()
    return stats


def resolve_bilibili_ugc_episodes(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    episodes_by_item: dict[str, list[EpisodeEntry]],
    *,
    out_shards_dir: Path | None = None,
    cred_path: Path | None = None,
    years: list[int] | None = None,
    limit: int = 0,
    force: bool = False,
    bili_client: Any | None = None,
) -> dict[str, Any]:
    """Backfill explicit `ep_map` on legacy Bilibili UGC multi-P/single sources via `x/web-interface/view`."""
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    target_out = out_shards_dir or shards_dir
    want_years = set(years) if years else None

    cat_by_id = {it.id: it for it in catalog}
    existing = load_all_manifest_records(shards_dir)

    bili = bili_client if bili_client is not None else _BiliDirectClient(cred_path=cred_path)
    owns_client = bili_client is None
    stats: dict[str, Any] = {
        "bvs_attempted": 0,
        "bvs_resolved": 0,
        "episodes_mapped": 0,
        "items_updated": 0,
        "breaker_tripped": False,
        "breaker_reason": "",
    }
    updates: dict[str, dict[str, Any]] = {}

    try:
        for iid, rec in sorted(existing.items()):
            if bili.breaker_tripped:
                break
            if rec.get("status") != "ok":
                continue
            cat_it = cat_by_id.get(iid)
            if want_years and (cat_it is None or cat_it.year not in want_years):
                continue
            webs = list(rec.get("web_sources") or ())
            if not webs:
                continue

            eps = episodes_by_item.get(iid) or []
            main_cnt = sum(1 for e in eps if e.ep_type == 0)
            is_single_work = bool(cat_it and (cat_it.platform == "剧场版" or main_cnt == 1))
            ignore_nums = _extract_title_ignore_nums((cat_it.title, cat_it.orig, *cat_it.aliases)) if cat_it else set()

            item_changed = False
            new_webs: list[dict[str, Any]] = []
            for ws in webs:
                ws_copy = dict(ws)
                wkind = str(ws_copy.get("kind") or "")
                if ws_copy.get("platform") == "bilibili" and wkind in ("bili_ugc_multip", "bili_ugc_single"):
                    has_ep_map = isinstance(ws_copy.get("ep_map"), dict) and len(ws_copy["ep_map"]) > 0
                    already_unavail = ws_copy.get("ep_map_status") in ("unavailable", "unmappable")
                    if (force or (not has_ep_map and not already_unavail)) and not bili.breaker_tripped:
                        segs = ws_copy.get("segments") or []
                        acc = str(ws_copy.get("access_tier") or "free_public")
                        # Fast zero-network single-video mapping when unambiguous
                        if wkind == "bili_ugc_single" and len(segs) == 1:
                            ek = extract_episode_key(
                                str(ws_copy.get("title") or ""),
                                is_movie_or_single=is_single_work,
                                title_ignore_nums=ignore_nums,
                            ) or ("1" if is_single_work else None)
                            if ek and VALID_EP_KEY_RE.match(ek):
                                ws_copy["ep_map"] = {
                                    ek: {"url": segs[0][0], "ranges": segs[0][1], "access_tier": acc}
                                }
                                stats["bvs_resolved"] += 1
                                stats["episodes_mapped"] += 1
                                item_changed = True
                                new_webs.append(ws_copy)
                                continue

                        if limit > 0 and stats["bvs_attempted"] >= limit:
                            new_webs.append(ws_copy)
                            continue
                        m_bv = _BILI_BV_RE.search(str(ws_copy.get("url") or "") + " " + str(ws_copy.get("source_key") or ""))
                        if m_bv:
                            bvid = m_bv.group(1)
                            stats["bvs_attempted"] += 1
                            vinfo = bili.video_view(bvid)
                            if vinfo and not bili.breaker_tripped:
                                seg_by_url = {str(s[0]): s[1] for s in segs if isinstance(s, list) and len(s) == 2}
                                pages = vinfo.get("pages") or []
                                em: dict[str, dict[str, Any]] = {}
                                for pg in pages:
                                    pnum = int(pg.get("page") or 0)
                                    ppart = str(pg.get("part") or "").strip()
                                    pdur = int(pg.get("duration") or 0)
                                    if pnum <= 0 or (len(pages) > 1 and DECOY_SP_PART_RE.search(ppart)):
                                        continue
                                    p_url = f"https://www.bilibili.com/video/{bvid}" + (f"?p={pnum}" if len(pages) > 1 else "")
                                    # Keep only pages present in verified segments (when segments exist)
                                    ranges = seg_by_url.get(p_url)
                                    if seg_by_url and ranges is None:
                                        if len(pages) == 1:
                                            ranges = seg_by_url.get(f"https://www.bilibili.com/video/{bvid}?p=1")
                                        if ranges is None:
                                            continue
                                    ek = extract_episode_key(
                                        ppart,
                                        is_movie_or_single=(len(pages) == 1 and is_single_work),
                                        title_ignore_nums=ignore_nums,
                                    )
                                    if ek and VALID_EP_KEY_RE.match(ek) and ek not in em:
                                        em[ek] = {
                                            "url": p_url,
                                            "ranges": ranges if ranges is not None else [[0, pdur]],
                                            "access_tier": acc,
                                        }
                                if em:
                                    ws_copy["ep_map"] = em
                                    ws_copy.pop("ep_map_status", None)
                                    stats["bvs_resolved"] += 1
                                    stats["episodes_mapped"] += len(em)
                                    item_changed = True
                                elif not has_ep_map and ws_copy.get("ep_map_status") != "unmappable":
                                    ws_copy["ep_map_status"] = "unmappable"
                                    item_changed = True
                            elif not bili.breaker_tripped and not has_ep_map and ws_copy.get("ep_map_status") != "unavailable":
                                ws_copy["ep_map_status"] = "unavailable"
                                item_changed = True
                new_webs.append(ws_copy)

            if item_changed:
                new_rec = dict(rec)
                new_rec["schema_version"] = SCHEMA_VERSION
                new_rec["web_sources"] = new_webs
                updates[iid] = new_rec
                stats["items_updated"] += 1
                if len(updates) >= 40:
                    upsert_manifest_records(target_out, updates)
                    updates.clear()
            if limit > 0 and stats["bvs_attempted"] >= limit:
                break

        if updates:
            upsert_manifest_records(target_out, updates)
            updates.clear()
    finally:
        stats["breaker_tripped"] = bili.breaker_tripped
        stats["breaker_reason"] = bili.breaker_reason
        if owns_client:
            bili.close()
    return stats


def resolve_youtube_episodes(
    manifest_dir: Path,
    catalog: list[CatalogItem],
    episodes_by_item: dict[str, list[EpisodeEntry]],
    *,
    api_key: str,
    out_shards_dir: Path | None = None,
    proxy_url: str | None = None,
    years: list[int] | None = None,
    limit_sources: int = 0,
    force: bool = False,
    yt_client: Any | None = None,
) -> dict[str, Any]:
    """Batch-resolve explicit `ep_map` for YouTube `yt_playlist` & `yt_video` sources via `videos.list` (50/unit)."""
    mdir = Path(manifest_dir)
    shards_dir = mdir / "shards"
    target_out = out_shards_dir or shards_dir
    want_years = set(years) if years else None

    cat_by_id = {it.id: it for it in catalog}
    existing = load_all_manifest_records(shards_dir)

    # 1. Collect all YouTube sources needing ep_map and all video IDs to batch-fetch
    work: list[tuple[str, int, list[tuple[str, str, list[Any]]]]] = []  # (iid, ws_idx, [(vid, url, ranges)])
    all_vids: list[str] = []

    for iid, rec in sorted(existing.items()):
        if rec.get("status") != "ok":
            continue
        cat_it = cat_by_id.get(iid)
        if want_years and (cat_it is None or cat_it.year not in want_years):
            continue
        webs = rec.get("web_sources") or []
        for ws_idx, ws in enumerate(webs):
            if not isinstance(ws, dict) or ws.get("platform") != "youtube":
                continue
            has_ep_map = isinstance(ws.get("ep_map"), dict) and len(ws["ep_map"]) > 0
            if has_ep_map and not force:
                continue
            segs = ws.get("segments") or []
            parsed_segs: list[tuple[str, str, list[Any]]] = []
            for s in segs:
                if not (isinstance(s, list) and len(s) == 2 and isinstance(s[0], str)):
                    continue
                m = _YT_VID_RE.search(s[0])
                if m:
                    parsed_segs.append((m.group(1), s[0], s[1]))
            if parsed_segs:
                work.append((iid, ws_idx, parsed_segs))
                all_vids.extend(v for v, _, _ in parsed_segs)
                if limit_sources > 0 and len(work) >= limit_sources:
                    break
        if limit_sources > 0 and len(work) >= limit_sources:
            break

    stats: dict[str, Any] = {
        "sources_queued": len(work),
        "unique_videos_fetched": 0,
        "sources_resolved": 0,
        "episodes_mapped": 0,
        "items_updated": 0,
        "quota_units": 0,
    }
    if not work:
        return stats

    yt = yt_client if yt_client is not None else _YouTubeV3Client(api_key, proxy_url=proxy_url)
    owns_client = yt_client is None
    try:
        uniq_vids = list(dict.fromkeys(all_vids))
        vmeta = yt.videos_batch(uniq_vids)
        stats["unique_videos_fetched"] = len(vmeta)

        updates: dict[str, dict[str, Any]] = {}
        for iid, ws_idx, parsed_segs in work:
            rec = updates.get(iid) or dict(existing[iid])
            webs = [dict(w) for w in (rec.get("web_sources") or ())]
            ws = webs[ws_idx]
            cat_it = cat_by_id.get(iid)
            eps = episodes_by_item.get(iid) or []
            main_cnt = sum(1 for e in eps if e.ep_type == 0)
            is_single_work = bool(cat_it and (cat_it.platform == "剧场版" or main_cnt == 1 or len(parsed_segs) == 1))
            ignore_nums = _extract_title_ignore_nums((cat_it.title, cat_it.orig, *cat_it.aliases)) if cat_it else set()
            acc = str(ws.get("access_tier") or "free_public")

            em: dict[str, dict[str, Any]] = {}
            for vid, url, ranges in parsed_segs:
                vm = vmeta.get(vid) or {}
                sn = vm.get("snippet") or {}
                vtitle = str(sn.get("title") or "").strip()
                if not vtitle:
                    continue
                if not (cat_it and cat_it.platform == "其他") and NON_EP_ITEM_RE.search(vtitle):
                    continue
                ek = extract_episode_key(
                    vtitle,
                    is_movie_or_single=(len(parsed_segs) == 1 and is_single_work),
                    title_ignore_nums=ignore_nums,
                )
                if ek and VALID_EP_KEY_RE.match(ek) and ek not in em:
                    em[ek] = {"url": url, "ranges": ranges, "access_tier": acc}

            if em:
                ws["ep_map"] = em
                rec["schema_version"] = SCHEMA_VERSION
                rec["web_sources"] = webs
                updates[iid] = rec
                stats["sources_resolved"] += 1
                stats["episodes_mapped"] += len(em)

        if updates:
            upsert_manifest_records(target_out, updates)
            stats["items_updated"] = len(updates)
    finally:
        stats["quota_units"] = getattr(yt, "quota_units", 0)
        if owns_client:
            yt.close()
    return stats
