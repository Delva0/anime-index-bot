"""Command-line interface for `anime-index-bot` (`anime-index` / `python -m anime_index_bot`)."""

from __future__ import annotations

import argparse
import asyncio
import datetime as _dt
import json
import sys
import time
from pathlib import Path
from typing import Any

from .catalog import (
    CatalogItem,
    build_sibling_tv_cutoff_map,
    export_catalog,
    find_default_catalog,
    is_item_nsfw,
    is_unaired,
    load_catalog,
    parse_iso_date,
    partition_shard,
    sample_stratified,
    update_catalog_from_bangumi_archive,
)
from .episode_resolver import (
    resolve_bilibili_pgc_episodes,
    resolve_bilibili_ugc_episodes,
    resolve_bt_episode_files_async,
    resolve_youtube_episodes,
)
from .episodes import find_default_episode_catalog, load_episode_catalog
from .report import generate_audit_report
from .rules import DEFAULT_MAX_CANDIDATES
from .store import (
    compile_sqlite,
    import_web_links_to_manifest,
    load_all_manifest_records,
    load_overrides,
    merge_shard_dirs,
    reconcile_manifest_with_catalog,
    upsert_manifest_records,
)
from .trackers import TrackerRateLimiter, build_http_clients, resolve_proxy_url
from .verifier import build_and_verify_item, verify_manifest
from .web_sync import sync_bilibili_incremental, sync_youtube_incremental


def _cmd_export_catalog(args: argparse.Namespace) -> int:
    db_path = Path(args.db)
    out_path = Path(args.out)
    count = export_catalog(db_path, out_path)
    size_kb = out_path.stat().st_size / 1024.0
    print(f"[export-catalog] Exported {count} items from {db_path} -> {out_path} ({size_kb:.1f} KiB)", flush=True)
    return 0


def _cmd_update_catalog(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    out_path = Path(args.out) if args.out else (mdir / "catalog.jsonl.gz")
    arch = Path(args.archive) if args.archive else None
    proxy_url = resolve_proxy_url(args.proxy)
    res = update_catalog_from_bangumi_archive(out_path, archive_path=arch, proxy_url=proxy_url)
    size_kb = out_path.stat().st_size / 1024.0
    rec_stats = {"reconciled_unaired": 0, "shards_written": 0}
    if (mdir / "shards").is_dir():
        rec_stats = reconcile_manifest_with_catalog(mdir, load_catalog(out_path))
    print(
        f"[update-catalog] Source={res['asset']} | prev={res['previous']} parsed={res['parsed']} "
        f"added=+{res['added']} updated={res['updated']} total={res['total']} "
        f"episodes={res.get('episodes_total', 0)} ({res.get('episodes_subjects', 0)} works) "
        f"reconciled_unaired={rec_stats['reconciled_unaired']} -> {out_path} ({size_kb:.1f} KiB)",
        flush=True,
    )
    return 0


def _cmd_resolve_episodes(args: argparse.Namespace) -> int:
    import os as _os

    mdir = Path(args.manifest_dir)
    cat_path = Path(args.catalog) if args.catalog else find_default_catalog(mdir)
    catalog = load_catalog(cat_path)
    ep_cat_p = Path(args.episodes_catalog) if args.episodes_catalog else find_default_episode_catalog(mdir)
    episodes_by_item = load_episode_catalog(ep_cat_p) if ep_cat_p else {}
    out_dir = Path(args.out_shards_dir) if args.out_shards_dir else None
    kind = str(args.kind).strip().lower()
    proxy_url = resolve_proxy_url(args.proxy) if args.proxy else None

    if kind == "bt":
        st = asyncio.run(
            resolve_bt_episode_files_async(
                mdir,
                catalog,
                episodes_by_item,
                out_shards_dir=out_dir,
                ids=args.ids,
                years=args.year,
                shard=args.shard,
                nsfw_only=bool(args.nsfw_only),
                exclude_sukebei=bool(args.exclude_sukebei),
                only_sukebei=bool(args.only_sukebei),
                top_k=int(args.top_k or 5),
                concurrency=int(args.concurrency or 4),
                proxy_url=proxy_url,
                max_minutes=args.max_minutes,
                limit=args.limit,
                force=bool(args.force),
            )
        )
        print(
            f"[resolve-episodes:bt] targets={st['targets_considered']} updated={st['items_updated']} "
            f"attempted={st['torrents_attempted']} resolved={st['torrents_resolved']} "
            f"failed={st['torrents_failed']} files_mapped={st['files_mapped']} elapsed={st['elapsed_s']}s",
            flush=True,
        )
        return 0

    if kind == "bili-pgc":
        cred_p = Path(args.cred_path) if args.cred_path else None
        st = resolve_bilibili_pgc_episodes(
            mdir,
            catalog,
            out_shards_dir=out_dir,
            cred_path=cred_p,
            years=args.year,
            limit=int(args.limit or 0),
            refresh_recent=not bool(args.no_recent_refresh),
            force=bool(args.force),
        )
        print(
            f"[resolve-episodes:bili-pgc] attempted={st['seasons_attempted']} resolved={st['seasons_resolved']} "
            f"episodes={st['episodes_mapped']} items={st['items_updated']} breaker={st['breaker_tripped']}",
            flush=True,
        )
        return 0

    if kind == "bili-ugc":
        cred_p = Path(args.cred_path) if args.cred_path else None
        st = resolve_bilibili_ugc_episodes(
            mdir,
            catalog,
            episodes_by_item,
            out_shards_dir=out_dir,
            cred_path=cred_p,
            years=args.year,
            limit=int(args.limit or 0),
            force=bool(args.force),
        )
        print(
            f"[resolve-episodes:bili-ugc] attempted={st['bvs_attempted']} resolved={st['bvs_resolved']} "
            f"episodes={st['episodes_mapped']} items={st['items_updated']} breaker={st['breaker_tripped']}",
            flush=True,
        )
        return 0

    if kind == "yt":
        api_key = (args.api_key or _os.environ.get("YOUTUBE_API_KEY") or "").strip()
        if not api_key:
            print("[resolve-episodes:yt] ERROR: Missing --api-key or YOUTUBE_API_KEY.", file=sys.stderr, flush=True)
            return 1
        st = resolve_youtube_episodes(
            mdir,
            catalog,
            episodes_by_item,
            api_key=api_key,
            out_shards_dir=out_dir,
            proxy_url=proxy_url,
            years=args.year,
            limit_sources=int(args.limit or 0),
            force=bool(args.force),
        )
        print(
            f"[resolve-episodes:yt] queued={st['sources_queued']} vids={st['unique_videos_fetched']} "
            f"resolved={st['sources_resolved']} episodes={st['episodes_mapped']} "
            f"items={st['items_updated']} quota_units={st['quota_units']}",
            flush=True,
        )
        return 0

    print(f"[resolve-episodes] Unknown --kind {kind!r}", file=sys.stderr)
    return 2


def _cmd_sync_youtube(args: argparse.Namespace) -> int:
    import os as _os

    mdir = Path(args.manifest_dir)
    api_key = (args.api_key or _os.environ.get("YOUTUBE_API_KEY") or "").strip()
    if not api_key:
        print("[sync-youtube] ERROR: Missing --api-key or YOUTUBE_API_KEY environment variable.", file=sys.stderr, flush=True)
        return 1
    cat_path = Path(args.catalog) if args.catalog else find_default_catalog(mdir)
    catalog = load_catalog(cat_path)
    proxy_url = resolve_proxy_url(args.proxy)
    ch_file = Path(args.channels_file) if args.channels_file else None
    by_item, stats = sync_youtube_incremental(
        mdir,
        catalog,
        api_key=api_key,
        channels_file=ch_file,
        proxy_url=proxy_url,
        max_channels=int(args.max_channels or 0),
        playlist_pages=int(args.playlist_pages or 2),
        recent_only_refresh=not bool(args.no_recent_refresh),
        force=bool(args.force),
    )
    print(
        f"[sync-youtube] channels={stats['channels_scanned']} seen={stats['playlists_seen']} "
        f"matched={stats['playlists_matched']} skipped={stats['playlists_skipped_known']} "
        f"verified={stats['playlists_verified']} rejected={stats['playlists_rejected']} "
        f"items={stats['items_updated']} quota_units={stats['quota_units']}",
        flush=True,
    )
    if args.out_web_json:
        out_p = Path(args.out_web_json)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(by_item, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"[sync-youtube] Wrote web delta -> {out_p} ({len(by_item)} items)", flush=True)
    elif by_item:
        import tempfile as _tf

        with _tf.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tf:
            json.dump(by_item, tf, ensure_ascii=False)
            tmp_p = Path(tf.name)
        try:
            imp = import_web_links_to_manifest(
                mdir,
                tmp_p,
                catalog_by_id={it.id: it for it in catalog},
                upgrade_all_schema=False,
            )
            print(
                f"[sync-youtube] Imported {imp['imported_links']} links across {imp['imported_items']} items "
                f"(newly_ok=+{imp['newly_ok_items']}, shards={imp['shards_written']})",
                flush=True,
            )
        finally:
            tmp_p.unlink(missing_ok=True)
    return 0


def _cmd_sync_bilibili(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    cat_path = Path(args.catalog) if args.catalog else find_default_catalog(mdir)
    catalog = load_catalog(cat_path)
    cred_p = Path(args.cred_path) if args.cred_path else None
    ups_p = Path(args.ups_file) if args.ups_file else None
    state_p = Path(args.state_file) if args.state_file else None
    tiers = tuple(t.strip() for t in str(args.tiers or "").split(",") if t.strip())
    proxy_bd = resolve_proxy_url(args.bangumi_data_proxy) if args.bangumi_data_proxy else None

    by_item, stats = sync_bilibili_incremental(
        mdir,
        catalog,
        cred_path=cred_p,
        ups_file=ups_p,
        state_file=state_p,
        tiers=tiers or ("T1_OFFICIAL", "T2_CLEAN_ARCHIVE", "T3_STRUCTURED_REUPLOAD"),
        pgc_pages=int(args.pgc_pages),
        max_ups=int(args.max_ups or 0),
        up_pages=int(args.up_pages or 1),
        max_catchup_pages=int(args.max_catchup_pages or 6),
        proxy_for_bangumi_data=proxy_bd,
    )
    if args.stats_json:
        sp = Path(args.stats_json)
        sp.parent.mkdir(parents=True, exist_ok=True)
        sp.write_text(json.dumps(stats, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    if not stats["is_login"]:
        print(
            "[sync-bilibili] WARN: Bilibili credential missing or expired (isLogin=False); "
            "PGC index synced, authenticated UP space scan skipped.",
            file=sys.stderr,
            flush=True,
        )
    if stats["breaker_tripped"]:
        print(
            f"[sync-bilibili] WARN: 4xx circuit breaker tripped ({stats['breaker_reason']}); stopped early safely.",
            file=sys.stderr,
            flush=True,
        )
    print(
        f"[sync-bilibili] login={stats['is_login']} pgc_pages={stats['pgc_pages_used']} "
        f"pgc_scanned={stats['pgc_scanned']} pgc_new={stats['pgc_matched']} "
        f"ups={stats['ups_completed']}/{stats['ups_total']} extra_pages={stats['catchup_extra_pages']} "
        f"up_seen={stats['up_videos_seen']} up_new={stats['up_videos_verified']} "
        f"dm_veto={stats['up_videos_rejected_dm']} items={stats['items_updated']} http_calls={stats['http_calls']}",
        flush=True,
    )
    if args.out_web_json:
        out_p = Path(args.out_web_json)
        out_p.parent.mkdir(parents=True, exist_ok=True)
        out_p.write_text(json.dumps(by_item, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(f"[sync-bilibili] Wrote web delta -> {out_p} ({len(by_item)} items)", flush=True)
    elif by_item:
        import tempfile as _tf

        with _tf.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as tf:
            json.dump(by_item, tf, ensure_ascii=False)
            tmp_p = Path(tf.name)
        try:
            imp = import_web_links_to_manifest(
                mdir,
                tmp_p,
                catalog_by_id={it.id: it for it in catalog},
                upgrade_all_schema=False,
            )
            print(
                f"[sync-bilibili] Imported {imp['imported_links']} links across {imp['imported_items']} items "
                f"(newly_ok=+{imp['newly_ok_items']}, shards={imp['shards_written']})",
                flush=True,
            )
        finally:
            tmp_p.unlink(missing_ok=True)
    return 0


def _select_sync_targets(
    catalog: list[CatalogItem],
    args: argparse.Namespace,
    today: _dt.date,
) -> list[CatalogItem]:
    items = list(catalog)

    if args.ids:
        by_id = {it.id: it for it in items}
        missing_ids = [i for i in args.ids if i not in by_id]
        if missing_ids:
            print(f"[sync] Warning: IDs not found in catalog: {', '.join(missing_ids)}", file=sys.stderr, flush=True)
        items = [by_id[i] for i in args.ids if i in by_id]
    else:
        if args.year:
            want_years = set(args.year)
            items = [it for it in items if it.year in want_years]
        if args.recent_days is not None:
            cutoff = today - _dt.timedelta(days=max(0, int(args.recent_days)))
            filtered: list[CatalogItem] = []
            for it in items:
                dt = parse_iso_date(it.date)
                if dt is not None and cutoff <= dt <= today:
                    filtered.append(it)
            items = filtered

    if args.aired_only:
        items = [it for it in items if not is_unaired(it, today=today)]

    if getattr(args, "nsfw_only", False):
        items = [it for it in items if is_item_nsfw(it)]

    if args.sample_stratified is not None:
        items = sample_stratified(items, int(args.sample_stratified), seed=int(args.seed), today=today)

    if args.shard:
        items = partition_shard(items, args.shard)

    if args.limit is not None and args.limit >= 0:
        items = items[: int(args.limit)]

    return items


async def _run_sync_async(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    shards_dir = mdir / "shards"
    out_shards_dir = Path(args.out_shards_dir) if args.out_shards_dir else shards_dir
    today = _dt.date.today()

    cat_path = Path(args.catalog) if args.catalog else find_default_catalog(mdir)
    catalog = load_catalog(cat_path)
    sibling_tv_map = build_sibling_tv_cutoff_map(catalog)
    targets = _select_sync_targets(catalog, args, today)

    existing = load_all_manifest_records(shards_dir)
    overrides = load_overrides(mdir / "overrides.json")

    if not args.force:
        todo: list[CatalogItem] = []
        for it in targets:
            cur = existing.get(it.id)
            if cur is None:
                todo.append(it)
                continue
            cur_status = str(cur.get("status") or "")
            if cur_status == "unaired" and not is_unaired(it, today=today):
                todo.append(it)
                continue
            if args.refresh_missing and cur_status == "missing":
                todo.append(it)
                continue
        targets = todo

    proxy_eff = resolve_proxy_url(args.proxy)
    max_seconds = (float(args.max_minutes) * 60.0) if (args.max_minutes is not None and float(args.max_minutes) > 0) else None
    print(
        f"[sync] Catalog={cat_path.name} ({len(catalog)} items), targets={len(targets)}, "
        f"existing={len(existing)}, concurrency={args.concurrency}, "
        f"max_candidates={args.max_candidates}, boxset_probe={args.boxset_probe}, "
        f"network={'proxy' if proxy_eff else 'direct'}"
        + (f", out_shards={out_shards_dir}" if args.out_shards_dir else "")
        + (f", max_minutes={args.max_minutes}" if max_seconds else ""),
        flush=True,
    )
    if not targets:
        return 0

    clients = build_http_clients(args.proxy)
    rate_limiter = TrackerRateLimiter(enabled=True)
    sem = asyncio.Semaphore(max(1, min(8, int(args.concurrency))))
    pending_writes: dict[str, dict[str, Any]] = {}
    write_lock = asyncio.Lock()
    counts = {"ok": 0, "missing": 0, "unaired": 0}
    tracker_hits: dict[str, int] = {}
    tracker_errs: dict[str, int] = {}
    total_cands = 0
    total_probes = 0
    done_cnt = 0
    budget_skipped = 0
    t0 = time.perf_counter()

    async def _flush_batch() -> None:
        async with write_lock:
            if not pending_writes:
                return
            batch = dict(pending_writes)
            pending_writes.clear()
        upsert_manifest_records(out_shards_dir, batch)

    only_trackers = {t.strip().lower() for t in (args.tracker or []) if t.strip()} or None

    async def _worker(it: CatalogItem) -> None:
        nonlocal done_cnt, total_cands, total_probes, budget_skipped
        async with sem:
            if max_seconds is not None and (time.perf_counter() - t0) >= max_seconds:
                budget_skipped += 1
                return
            prev_rec = None if args.replace else existing.get(it.id)
            rec = await build_and_verify_item(
                clients=clients,
                item=it,
                overrides=overrides,
                existing_record=prev_rec,
                today=today,
                max_candidates=int(args.max_candidates),
                boxset_probe=int(args.boxset_probe),
                sibling_tv_after=sibling_tv_map.get(it.id, ""),
                rate_limiter=rate_limiter,
                only_trackers=only_trackers,
            )
            st = str(rec.get("status") or "missing")
            counts[st] = counts.get(st, 0) + 1
            cands = rec.get("candidates") or []
            total_cands += len(cands)
            for c in cands:
                for tr in c.get("trackers") or ():
                    tracker_hits[tr] = tracker_hits.get(tr, 0) + 1
            for tname, terr in (rec.get("tracker_errors") or {}).items():
                k = f"{tname}:{terr}"
                tracker_errs[k] = tracker_errs.get(k, 0) + 1
            probes = int(rec.get("boxset_probes") or 0)
            total_probes += probes
            done_cnt += 1
            if cands:
                packs = sum(1 for c in cands if (c.get("meta") or {}).get("is_pack"))
                zh_cnt = sum(1 for c in cands if (c.get("meta") or {}).get("has_zh"))
                max_s = max(int(c.get("seeders") or 0) for c in cands)
                p_info = f"cands={len(cands)} packs={packs} zh={zh_cnt} maxS={max_s}" + (f" probe={probes}" if probes else "")
            else:
                notes = ",".join(rec.get("audit_notes") or [])
                p_info = notes or "empty"
            print(
                f"  [{done_cnt}/{len(targets)}] {it.id} ({it.year or '—'} {it.platform}) "
                f"{it.title[:28]} -> {st} ({p_info})",
                flush=True,
            )
            need_flush = False
            async with write_lock:
                pending_writes[it.id] = rec
                if len(pending_writes) >= 25:
                    need_flush = True
            if need_flush:
                await _flush_batch()

    try:
        await asyncio.gather(*(_worker(it) for it in targets))
        await _flush_batch()
    finally:
        for c in clients:
            await c.aclose()

    elapsed = time.perf_counter() - t0
    avg_c = (total_cands / counts["ok"]) if counts["ok"] > 0 else 0.0
    per_item = (elapsed / done_cnt) if done_cnt else 0.0
    print(
        f"[sync] Completed {done_cnt}/{len(targets)} items in {elapsed:.1f}s ({per_item:.2f}s/item): "
        f"ok={counts['ok']} (total_cands={total_cands}, avg={avg_c:.1f}/ok, boxset_probes={total_probes}), "
        f"missing={counts['missing']}, unaired={counts['unaired']}"
        + (f", budget_skipped={budget_skipped}" if budget_skipped else ""),
        flush=True,
    )
    print(
        f"[sync] Tracker telemetry: hits={dict(sorted(tracker_hits.items()))} "
        f"errors={dict(sorted(tracker_errs.items()))}",
        flush=True,
    )
    return 0


def _cmd_sync(args: argparse.Namespace) -> int:
    return asyncio.run(_run_sync_async(args))


def _cmd_merge_shards(args: argparse.Namespace) -> int:
    target = Path(args.manifest_dir) / "shards"
    sources = [Path(p) for p in args.inputs]
    total = merge_shard_dirs(sources, target, max_candidates=int(args.max_candidates))
    print(f"[merge-shards] Monotonically merged {len(sources)} shard dirs -> {target} ({total} total items)", flush=True)
    return 0


def _cmd_import_web(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    cat_map = _load_optional_catalog_map(mdir, args.catalog)
    stats = import_web_links_to_manifest(
        mdir,
        Path(args.source),
        catalog_by_id=cat_map,
        upgrade_all_schema=not args.no_upgrade_schema,
    )
    print(
        f"[import-web] Imported {stats['imported_links']} web sources across {stats['imported_items']} items "
        f"(newly_ok=+{stats['newly_ok_items']}, multi_source={stats['multi_source_items']}, "
        f"skipped_unaired={stats['skipped_unaired']}, skipped_unknown={stats['skipped_unknown_id']}, "
        f"schema_upgraded={stats['schema_upgraded']}, shards_written={stats['shards_written']})",
        flush=True,
    )
    return 0


def _load_optional_catalog_map(mdir: Path, explicit_catalog: str | None) -> dict[str, CatalogItem] | None:
    if explicit_catalog:
        return {it.id: it for it in load_catalog(Path(explicit_catalog))}
    for cand in (mdir / "catalog.jsonl.gz", mdir / "catalog.jsonl"):
        if cand.exists():
            return {it.id: it for it in load_catalog(cand)}
    return None


def _cmd_verify(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    sdir = Path(args.shards_dir) if args.shards_dir else None
    cat_map = _load_optional_catalog_map(mdir, args.catalog)

    rep = verify_manifest(mdir, shards_dir=sdir, catalog_by_id=cat_map)
    if args.json:
        print(json.dumps(rep.to_dict(), ensure_ascii=False, indent=2))
    else:
        st = rep.stats
        verdict = "PASS" if rep.ok else "FAIL"
        print(
            f"[verify] {verdict} ({rep.elapsed_ms}ms) | shards={st.get('shard_files', 0)} "
            f"items={st.get('total_items', 0)} (ok={st.get('ok', 0)}, missing={st.get('missing', 0)}, "
            f"unaired={st.get('unaired', 0)}) | bt={st.get('total_candidates', 0)} "
            f"(items={st.get('ok_with_bt', 0)}, avg={st.get('avg_candidates_per_ok', 0)}/ok) | "
            f"web={st.get('total_web_sources', 0)} (items={st.get('ok_with_web', 0)}, "
            f"bili={st.get('total_bilibili_sources', 0)}, yt={st.get('total_youtube_sources', 0)}, "
            f"both={st.get('ok_with_bt_and_web', 0)}) | "
            f"errors={len(rep.errors)} warnings={len(rep.warnings)}",
            flush=True,
        )
        for e in rep.errors[:50]:
            print(f"  ERROR   [{e.code}] {e.item_id} ({e.shard}): {e.message}", file=sys.stderr, flush=True)
        if len(rep.errors) > 50:
            print(f"  ... and {len(rep.errors) - 50} more errors", file=sys.stderr, flush=True)
        for w in rep.warnings[:30]:
            print(f"  WARNING [{w.code}] {w.item_id} ({w.shard}): {w.message}", flush=True)
        if len(rep.warnings) > 30:
            print(f"  ... and {len(rep.warnings) - 30} more warnings", flush=True)

    if args.strict and not rep.ok:
        return 1
    if args.fail_on_warnings and rep.warnings:
        return 1
    return 0


def _cmd_compile(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    if not args.skip_verify:
        rep = verify_manifest(mdir, catalog_by_id=_load_optional_catalog_map(mdir, None))
        if not rep.ok:
            print(f"[compile] Refusing to compile: manifest failed verification with {len(rep.errors)} error(s).", file=sys.stderr)
            for e in rep.errors[:20]:
                print(f"  ERROR [{e.code}] {e.item_id} ({e.shard}): {e.message}", file=sys.stderr)
            return 1
    res = compile_sqlite(mdir, Path(args.out))
    size_kb = res["size_bytes"] / 1024.0
    print(
        f"[compile] Built {res['out_db']} ({size_kb:.1f} KiB) | "
        f"items={res['total_items']} (ok={res['ok_items']}, missing={res['missing_items']}, "
        f"unaired={res['unaired_items']}), bt={res['total_candidates']} (with_files={res['bt_candidates_with_files']}), "
        f"web={res['total_web_sources']} (bili={res['total_bilibili_sources']}, yt={res['total_youtube_sources']}, "
        f"with_ep_map={res['web_sources_with_ep_map']}), "
        f"episodes={res['total_episodes']} (covered={res['episodes_with_sources']}, ep_sources={res['total_episode_sources']})",
        flush=True,
    )
    return 0


def _cmd_report(args: argparse.Namespace) -> int:
    mdir = Path(args.manifest_dir)
    cat_map = _load_optional_catalog_map(mdir, None)
    vrep = verify_manifest(mdir, catalog_by_id=cat_map)
    out = generate_audit_report(mdir, Path(args.out), verification=vrep)
    print(f"[report] Wrote human-reviewable full-pool audit report -> {out}", flush=True)
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="anime-index",
        description="Low-cost full-catalog anime static magnet pool bot (Schema v2 — Public Full Pool).",
    )
    sub = p.add_subparsers(dest="command", required=True)

    # export-catalog
    pe = sub.add_parser("export-catalog", help="Export read-only Bangumi anime.db -> compact manifest/catalog.jsonl.gz")
    pe.add_argument(
        "--db",
        required=True,
        help="Read-only path to Bangumi anime.db",
    )
    pe.add_argument("--out", default="manifest/catalog.jsonl.gz", help="Output .jsonl.gz or .jsonl path")
    pe.set_defaults(func=_cmd_export_catalog)

    # update-catalog
    pu = sub.add_parser("update-catalog", help="Monotonically update manifest/catalog.jsonl.gz from latest bangumi/Archive release")
    pu.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pu.add_argument("--out", default=None, help="Output path (default: <manifest-dir>/catalog.jsonl.gz)")
    pu.add_argument("--archive", default=None, help="Optional local bangumi/Archive dump-*.zip path (offline mode)")
    pu.add_argument("--proxy", default=None, help="Optional HTTP/HTTPS proxy URL")
    pu.set_defaults(func=_cmd_update_catalog)

    # sync-youtube
    pyt = sub.add_parser("sync-youtube", help="Incremental YouTube Data API v3 sync over curated official channels & bangumi-data")
    pyt.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pyt.add_argument("--catalog", default=None, help="Path to catalog.jsonl.gz")
    pyt.add_argument("--api-key", default=None, help="YouTube Data API v3 key (or YOUTUBE_API_KEY env)")
    pyt.add_argument("--channels-file", default=None, help="Curated YT channels JSON (default: <manifest-dir>/sources/yt_channels.json)")
    pyt.add_argument("--out-web-json", default=None, help="Write delta JSON instead of modifying manifest/shards directly")
    pyt.add_argument("--proxy", default=None, help="Optional HTTP/HTTPS proxy URL")
    pyt.add_argument("--max-channels", type=int, default=0, help="Optional cap on channels scanned (0 = all)")
    pyt.add_argument("--playlist-pages", type=int, default=2, help="Playlist pages (50/page) per channel (default: 2)")
    pyt.add_argument("--no-recent-refresh", action="store_true", help="Do not re-check already-known playlists for recent anime")
    pyt.add_argument("--force", action="store_true", help="Force re-check all matched playlists")
    pyt.set_defaults(func=_cmd_sync_youtube)

    # sync-bilibili
    pb = sub.add_parser("sync-bilibili", help="Direct domestic-IP incremental Bilibili PGC + curated T1-T3 UP space sync")
    pb.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pb.add_argument("--catalog", default=None, help="Path to catalog.jsonl.gz")
    pb.add_argument("--cred-path", default=None, help="Bilibili credential.json path (default: ~/.bilibili-cli/credential.json)")
    pb.add_argument("--ups-file", default=None, help="Curated Bili UPs JSON (default: <manifest-dir>/sources/bili_ups.json)")
    pb.add_argument("--tiers", default="T1_OFFICIAL,T2_CLEAN_ARCHIVE,T3_STRUCTURED_REUPLOAD", help="Comma-separated UP tiers to scan")
    pb.add_argument("--pgc-pages", type=int, default=12, help="Base PGC index pages per type (default: 12; auto-scales on outages; 0 = full)")
    pb.add_argument("--max-ups", type=int, default=0, help="Optional cap on UPs scanned (0 = all)")
    pb.add_argument("--up-pages", type=int, default=1, help="Base pages per UP space on initial run (default: 1)")
    pb.add_argument("--max-catchup-pages", type=int, default=6, help="Max adaptive catch-up pages per UP when recovering from outage/expired cookie (default: 6 = 180 videos)")
    pb.add_argument("--state-file", default=None, help="Persistent JSON watermark file for self-healing outage catch-up")
    pb.add_argument("--stats-json", default=None, help="Optional path to write structured JSON telemetry stats")
    pb.add_argument("--bangumi-data-proxy", default=None, help="Optional proxy ONLY for fetching bangumi-data JSON (Bilibili itself ALWAYS stays direct)")
    pb.add_argument("--out-web-json", default=None, help="Write delta JSON instead of modifying manifest/shards directly")
    pb.set_defaults(func=_cmd_sync_bilibili)

    # resolve-episodes
    pre = sub.add_parser("resolve-episodes", help="Resolve explicit per-episode BT file trees (`files`) and Web `ep_map` pointers (Schema v4)")
    pre.add_argument("--kind", required=True, choices=["bt", "bili-pgc", "bili-ugc", "yt"], help="Source kind to resolve")
    pre.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pre.add_argument("--out-shards-dir", default=None, help="Optional separate shard output directory for conflict-free delta merge")
    pre.add_argument("--catalog", default=None, help="Path to catalog.jsonl.gz")
    pre.add_argument("--episodes-catalog", default=None, help="Path to catalog_episodes.jsonl.gz")
    pre.add_argument("--ids", nargs="+", default=None, help="Specific Bangumi IDs")
    pre.add_argument("--year", type=int, action="append", default=None, help="Filter by release year (repeatable)")
    pre.add_argument("--shard", default=None, help="1-indexed CI matrix shard slice K/M (e.g. 1/20, for --kind bt)")
    pre.add_argument("--nsfw-only", action="store_true", help="Restrict to NSFW items only")
    pre.add_argument("--exclude-sukebei", action="store_true", help="Skip sukebei.nyaa.si torrent downloads (for cloud runners)")
    pre.add_argument("--only-sukebei", action="store_true", help="Only resolve sukebei.nyaa.si torrents (for local proxy runner)")
    pre.add_argument("--top-k", type=int, default=5, help="Max BT candidates resolved per anime (default: 5)")
    pre.add_argument("--concurrency", type=int, default=4, help="Concurrent BT torrent downloads (default: 4)")
    pre.add_argument("--proxy", default=None, help="Optional HTTP/HTTPS proxy URL")
    pre.add_argument("--api-key", default=None, help="YouTube Data API v3 key (for --kind yt)")
    pre.add_argument("--cred-path", default=None, help="Bilibili credential.json path (for --kind bili-pgc / bili-ugc)")
    pre.add_argument("--max-minutes", type=float, default=None, help="Optional graceful runtime budget in minutes")
    pre.add_argument("--limit", type=int, default=None, help="Optional max items/seasons/sources cap")
    pre.add_argument("--no-recent-refresh", action="store_true", help="Do not re-check recent PGC seasons that already have ep_map")
    pre.add_argument("--force", action="store_true", help="Re-resolve entries that already have files/ep_map")
    pre.set_defaults(func=_cmd_resolve_episodes)

    # sync
    ps = sub.add_parser("sync", help="Collect ample valid magnets into the low-cost static full pool (monotonic union)")
    ps.add_argument("--manifest-dir", default="manifest", help="Manifest root directory (contains shards/ and overrides.json)")
    ps.add_argument("--out-shards-dir", default=None, help="Optional separate shard output directory for CI delta shards")
    ps.add_argument("--catalog", default=None, help="Path to catalog.jsonl.gz or anime.db (auto-detected if omitted)")
    ps.add_argument("--ids", nargs="+", default=None, help="Specific Bangumi IDs (e.g. bgm:328609 bgm:400602)")
    ps.add_argument("--year", type=int, action="append", default=None, help="Filter by release year (repeatable)")
    ps.add_argument("--recent-days", type=int, default=None, help="Filter to items aired within last N days")
    ps.add_argument("--sample-stratified", type=int, default=None, help="Deterministically sample N items stratified by era & platform/NSFW")
    ps.add_argument("--seed", type=int, default=42, help="Random seed for --sample-stratified (default: 42)")
    ps.add_argument("--shard", default=None, help="1-indexed CI matrix shard slice K/M (e.g. 1/20)")
    ps.add_argument("--aired-only", action="store_true", help="Exclude unaired future items before sampling/syncing")
    ps.add_argument("--nsfw-only", action="store_true", help="Restrict sync targets to NSFW catalog items only")
    ps.add_argument("--tracker", action="append", default=None, help="Restrict search to specific tracker(s): mikan, dmhy, nyaa, sukebei, acgnx (repeatable)")
    ps.add_argument("--force", action="store_true", help="Re-sync existing items (monotonically unioning new hashes)")
    ps.add_argument("--replace", action="store_true", help="With --force, discard previous candidates instead of monotonic union")
    ps.add_argument("--refresh-missing", action="store_true", help="Also re-check existing `missing` items")
    ps.add_argument("--concurrency", type=int, default=3, help="Concurrent anime queries (1..8, default: 3)")
    ps.add_argument("--max-candidates", type=int, default=DEFAULT_MAX_CANDIDATES, help=f"Max candidates per anime (default: {DEFAULT_MAX_CANDIDATES})")
    ps.add_argument("--boxset-probe", type=int, default=2, help="Max `.torrent` probes ONLY for ambiguous boxsets when direct hits < 2 (0 = strict zero .torrent downloads)")
    ps.add_argument("--max-minutes", type=float, default=None, help="Optional graceful runtime budget in minutes (flushes & exits 0 before CI timeout)")
    ps.add_argument("--proxy", default=None, help="Optional HTTP/HTTPS proxy URL (auto-detects env; direct when unset)")
    ps.add_argument("--limit", type=int, default=None, help="Optional max items cap after selection")
    ps.set_defaults(func=_cmd_sync)

    # merge-shards
    pm = sub.add_parser("merge-shards", help="Deterministically merge shard directories with monotonic BT & Web union")
    pm.add_argument("--manifest-dir", default="manifest", help="Target manifest root directory")
    pm.add_argument("--max-candidates", type=int, default=DEFAULT_MAX_CANDIDATES, help=f"Max candidates per anime (default: {DEFAULT_MAX_CANDIDATES})")
    pm.add_argument("inputs", nargs="+", help="One or more shard directories to merge into manifest/shards")
    pm.set_defaults(func=_cmd_merge_shards)

    # import-web
    pi = sub.add_parser("import-web", help="Monotonically import verified Bilibili/YouTube links (video_links.db or JSON) into Schema v3 shards")
    pi.add_argument("--manifest-dir", default="manifest", help="Target manifest root directory")
    pi.add_argument("--source", required=True, help="Path to video_links.db (SQLite) or anime_links_compact.json")
    pi.add_argument("--catalog", default=None, help="Optional catalog path for unaired & ID validation")
    pi.add_argument("--no-upgrade-schema", action="store_true", help="Only upgrade touched items instead of all shards to Schema v3")
    pi.set_defaults(func=_cmd_import_web)

    # verify
    pv = sub.add_parser("verify", help="Run zero-network deterministic quality-gate audit over entire full-pool manifest")
    pv.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pv.add_argument("--shards-dir", default=None, help="Optional override shards directory (default: <manifest-dir>/shards)")
    pv.add_argument("--catalog", default=None, help="Optional catalog path for cross-checking aliases & unaired status")
    pv.add_argument("--strict", action="store_true", help="Exit non-zero on ANY quality-gate error")
    pv.add_argument("--fail-on-warnings", action="store_true", help="Also exit non-zero on warnings")
    pv.add_argument("--json", action="store_true", help="Output structured JSON report")
    pv.set_defaults(func=_cmd_verify)

    # compile
    pc = sub.add_parser("compile", help="Compile verified full-pool manifest shards into compact SQLite dist/anime_pool.db")
    pc.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pc.add_argument("--out", default="dist/anime_pool.db", help="Output SQLite DB path")
    pc.add_argument("--skip-verify", action="store_true", help="Skip pre-compile strict verification gate")
    pc.set_defaults(func=_cmd_compile)

    # report
    pr = sub.add_parser("report", help="Generate human-reviewable Full-Pool audit & abundance report")
    pr.add_argument("--manifest-dir", default="manifest", help="Manifest root directory")
    pr.add_argument("--out", default="reports/audit_report.md", help="Output Markdown path")
    pr.set_defaults(func=_cmd_report)

    return p


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))
