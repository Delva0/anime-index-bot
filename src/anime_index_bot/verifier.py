"""Schema v2 Public Full-Pool (`全表`) Builder & Zero-Network Strict Offline Auditor:
  1. `build_and_verify_item`: Low-cost, zero-device-bias full-pool collector. Collects ample authentic
     magnet/BT candidates across all trackers with ZERO upfront `.torrent` downloads for normal items
     (optional lightweight `boxset_probe` ONLY when direct hits < 2 and ambiguous franchise boxsets exist),
     rejecting ONLY universally bad/wrong releases and monotonically unioning with existing records.
  2. `verify_manifest`: Ultra-fast (<200ms), zero-network deterministic auditor over EVERY candidate
     in EVERY shard JSONL file.
"""

from __future__ import annotations

import datetime as _dt
import json
import re
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import httpx

from . import SCHEMA_VERSION, SUPPORTED_SCHEMA_VERSIONS
from .bencode import verify_torrent_bytes
from .catalog import (
    CatalogItem,
    build_sibling_tv_cutoff_map,
    is_item_nsfw,
    is_unaired,
    parse_bgm_id,
    parse_iso_date,
    shard_name_for_item,
)
from .episodes import VALID_EP_KEY_RE
from .rules import (
    DEFAULT_MAX_CANDIDATES,
    MIN_RELEVANCE_VERIFIED,
    build_search_queries,
    build_strict_ref_titles,
    check_candidate_universal_gates,
    cjk_chars,
    compute_title_relevance,
    extract_franchise_and_subtitles,
    fold_cjk,
    is_promo_video_path,
    latin_tokens,
    merge_candidate_lists,
    normalize_info_hash,
    select_full_pool_candidates,
    verify_source_files_against_item,
)
from .store import (
    VALID_WEB_ACCESS_TIERS,
    VALID_WEB_KINDS,
    VALID_WEB_PLATFORMS,
    Overrides,
    apply_overrides_to_record,
    iter_shard_files,
    load_overrides,
)
from .trackers import TrackerRateLimiter, fetch_torrent_bytes, search_anime_trackers

VALID_STATUSES = frozenset({"ok", "missing", "unaired"})
_HEX40_STRICT_RE = re.compile(r"^[0-9a-f]{40}$")
_BOXSET_RE = re.compile(
    r"(?:全集|合集|全\s*\d+\s*[季期]|s0?1\s*[-~+]\s*s0?\d|season\s*1\s*[-~+&]\s*\d|collection|complete|box|系列)",
    re.I,
)


def _find_matching_proof_path(
    *,
    title: str,
    orig: str,
    aliases: tuple[str, ...],
    platform: str,
    files: list[dict[str, Any]],
) -> str:
    """Return the single concise decoded non-promo file path (preferring main videos over extras)
    proving a franchise boxset contains this item."""
    _, sub_tokens = extract_franchise_and_subtitles(title=title, orig=orig, aliases=aliases)
    item_combo = " ".join(s for s in (title, orig, *(aliases or ())) if s)
    ordered_files = [
        *[f for f in files if not f.get("extra")],
        *[f for f in files if f.get("extra")],
    ]
    eligible = [
        str(f.get("path") or "")
        for f in ordered_files
        if str(f.get("path") or "") and not is_promo_video_path(str(f.get("path") or ""), item_combo)
    ]
    for p in eligible:
        p_fold = fold_cjk(p)
        p_cjk = cjk_chars(p)
        p_lat = set(latin_tokens(p))
        for tok in sub_tokens:
            if re.search(r"[\u3040-\u9fff]", tok) and tok in p_cjk:
                return p
            if len(tok) >= 4 and (tok in p_lat or tok in p_fold):
                return p
            if len(tok) >= 2 and re.search(rf"(?<![a-z0-9]){re.escape(tok)}(?![a-z0-9])", p_fold):
                if re.search(r"(?:gyakushuu|counterattack|逆袭|逆襲|special|ova|movie|drama)", p_fold):
                    return p
    if (platform or "").strip().lower() in ("ova", "oad"):
        for p in eligible:
            if re.search(r"(?<![A-Za-z0-9])(?:OVA|OAD)(?![A-Za-z0-9])", p, re.I):
                return p
    return eligible[0] if eligible else ""


def _format_pool_candidate(
    cand: dict[str, Any],
    *,
    today_iso: str,
    boxset_proof: str = "",
    resolved_torrent_url: str | None = None,
    size_bytes_override: int = 0,
) -> dict[str, Any]:
    ih = str(cand["info_hash"]).strip().lower()
    size_bytes = int(size_bytes_override or cand.get("size_bytes") or 0)
    raw_meta = cand.get("meta") if isinstance(cand.get("meta"), dict) else cand

    meta: dict[str, Any] = {
        "res": str(raw_meta.get("res") or ""),
        "container": str(raw_meta.get("container") or ""),
        "sub_lang": str(raw_meta.get("sub_lang") or ""),
        "has_zh": bool(raw_meta.get("has_zh")),
        "media": str(raw_meta.get("media") or ""),
        "is_pack": bool(raw_meta.get("is_pack")),
    }
    ep_lbl = str(raw_meta.get("ep") or raw_meta.get("ep_label") or "")
    if ep_lbl:
        meta["ep"] = ep_lbl

    # Omit redundant `magnet` string in JSONL shards (~50% storage reduction; `build_magnet(info_hash, title)`
    # reconstructs the full tracker-enriched URI deterministically on demand).
    rec: dict[str, Any] = {
        "info_hash": ih,
        "title": str(cand.get("title") or ""),
        "group": str(cand.get("group") or ""),
        "trackers": sorted(str(t) for t in set(cand.get("trackers") or []) if str(t)),
        "torrent_url": resolved_torrent_url or cand.get("torrent_url") or None,
        "page_url": str(cand.get("page_url") or "") or None,
        "published": str(cand.get("published") or ""),
        "size_bytes": size_bytes,
        "seeders": int(cand.get("seeders") or 0),
        "leechers": int(cand.get("leechers") or 0),
        "downloads": int(cand.get("downloads") or 0),
        "trusted": bool(cand.get("trusted")),
        "meta": meta,
        "relevance": round(float(cand.get("relevance") or 0.0), 3),
        "first_seen": str(cand.get("first_seen") or today_iso),
        "last_seen": today_iso,
    }
    if boxset_proof:
        rec["boxset_proof"] = boxset_proof
    if cand.get("pinned"):
        rec["pinned"] = True
    return rec


def _candidate_passes_universal_gates(
    cand: dict[str, Any],
    *,
    item: CatalogItem,
    strict_refs: list[str],
    franchise_heads: list[str],
    banned: set[str],
    sibling_tv_after: str = "",
) -> tuple[bool, str]:
    """Re-verify any candidate (new OR historical from existing shard) against universal-bad gates."""
    ih = str(cand.get("info_hash") or "").strip().lower()
    if not _HEX40_STRICT_RE.match(ih):
        return False, "invalid_info_hash"
    if ih in banned:
        return False, "blacklisted"
    if cand.get("pinned"):
        return True, ""

    nsfw_flag = is_item_nsfw(item)
    stitle = str(cand.get("title") or "")
    gate_fails = check_candidate_universal_gates(
        cand_title=stitle,
        size_bytes=int(cand.get("size_bytes") or 0),
        cand_published=str(cand.get("published") or ""),
        anime_date=item.date,
        anime_year=item.year,
        platform=item.platform,
        item_title=item.title,
        item_orig=item.orig,
        item_aliases=item.aliases,
        sibling_tv_after=sibling_tv_after,
        is_nsfw=nsfw_flag,
        first_only=True,
    )
    if gate_fails:
        return False, gate_fails[0][0]

    rel = compute_title_relevance(stitle, strict_refs, is_nsfw=nsfw_flag, platform=item.platform)
    if rel >= MIN_RELEVANCE_VERIFIED:
        return True, ""

    proof = str(cand.get("boxset_proof") or "").strip()
    if proof and franchise_heads:
        head_rel = compute_title_relevance(stitle, franchise_heads, is_nsfw=nsfw_flag, platform=item.platform)
        f_ok2, _, fp_ok = verify_source_files_against_item(
            title=item.title,
            orig=item.orig,
            aliases=item.aliases,
            platform=item.platform,
            year=item.year,
            source_title=stitle,
            files=[{"path": proof, "size": 200_000_000, "extra": False}],
            needs_file_proof=True,
        )
        if head_rel >= 0.72 and f_ok2 and fp_ok:
            return True, ""

    return False, "low_relevance"


async def build_and_verify_item(
    *,
    clients: list[httpx.AsyncClient],
    item: CatalogItem,
    overrides: Overrides | None = None,
    existing_record: dict[str, Any] | None = None,
    today: _dt.date | None = None,
    max_candidates: int = DEFAULT_MAX_CANDIDATES,
    boxset_probe: int = 2,
    sibling_tv_after: str = "",
    rate_limiter: TrackerRateLimiter | None = None,
    only_trackers: set[str] | None = None,
) -> dict[str, Any]:
    """Low-cost full-pool (`全表`) sync for one `CatalogItem`:
      - ZERO `.torrent` downloads for all direct-match candidates!
      - Optional `boxset_probe` (<=2 tiny `.torrent` fetches ONLY when direct hits < 2 and ambiguous boxsets exist).
      - Monotonically unions with `existing_record["candidates"]` by `info_hash` and prunes universally-bad entries.
    """
    ref_today = today or _dt.date.today()
    today_iso = ref_today.isoformat()
    checked_at = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ov = overrides or Overrides()
    queries = build_search_queries(title=item.title, orig=item.orig, aliases=item.aliases)

    base_rec: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "id": item.id,
        "title": item.title,
        "orig": item.orig,
        "platform": item.platform,
        "year": item.year,
        "date": item.date,
        "nsfw": is_item_nsfw(item),
        "status": "unaired",
        "checked_at": checked_at,
        "queries": queries,
        "candidates": [],
        "audit_notes": [],
        "reject_summary": {},
    }
    if sibling_tv_after:
        base_rec["sibling_tv_after"] = sibling_tv_after

    # Strict temporal physics gate: ZERO scraping on un-aired future works!
    if is_unaired(item, today=ref_today):
        base_rec["audit_notes"] = ["unaired_skipped"]
        return base_rec

    banned = ov.blacklisted_for(item.id)
    search_res = await search_anime_trackers(
        clients=clients,
        item=item,
        blacklisted_hashes=banned,
        limit=max(60, max_candidates * 2),
        sibling_tv_after=sibling_tv_after,
        rate_limiter=rate_limiter,
        only_trackers=only_trackers,
    )
    raw_candidates = list(search_res.get("candidates") or [])
    reject_summary: dict[str, int] = dict(search_res.get("reject_counts") or {})
    tracker_errors: dict[str, str] = dict(search_res.get("tracker_errors") or {})
    audit_notes: list[str] = []

    if search_res.get("executed_queries"):
        base_rec["queries"] = {
            **dict(search_res.get("queries") or queries),
            "executed": list(search_res["executed_queries"]),
        }
    if tracker_errors:
        base_rec["tracker_errors"] = tracker_errors

    # Split direct matches (ZERO .torrent download!) vs ambiguous franchise boxsets
    direct_raw = [c for c in raw_candidates if not c.get("needs_file_proof")]
    boxset_raw = [c for c in raw_candidates if c.get("needs_file_proof")]

    incoming_pool: list[dict[str, Any]] = [
        _format_pool_candidate(c, today_iso=today_iso) for c in direct_raw
    ]

    # Optional surgical `.torrent` proof ONLY when direct hits < 2 and ambiguous franchise boxsets exist
    probes_used = 0
    if boxset_probe > 0 and len(incoming_pool) < 2 and boxset_raw:
        for cand in boxset_raw[: max(0, int(boxset_probe))]:
            probes_used += 1
            ih = str(cand["info_hash"]).lower()
            raw_bytes, resolved_url, dl_err = await fetch_torrent_bytes(
                clients,
                torrent_url=cand.get("torrent_url"),
                page_url=cand.get("page_url"),
                rate_limiter=rate_limiter,
            )
            if raw_bytes is None:
                err_k = dl_err or "boxset_no_torrent_url"
                reject_summary[err_k] = reject_summary.get(err_k, 0) + 1
                continue
            tcheck = verify_torrent_bytes(raw_bytes, expected_info_hash=ih)
            if not tcheck.passed:
                reason = tcheck.reject_reason or "boxset_torrent_invalid"
                reject_summary[reason] = reject_summary.get(reason, 0) + 1
                continue
            files_ok, files_err, fp_ok = verify_source_files_against_item(
                title=item.title,
                orig=item.orig,
                aliases=item.aliases,
                platform=item.platform,
                year=item.year,
                source_title=str(cand.get("title") or ""),
                files=tcheck.files,
                needs_file_proof=True,
            )
            if not (files_ok and fp_ok):
                err_tag = files_err.split("(")[0] or "boxset_missing_target_file"
                reject_summary[err_tag] = reject_summary.get(err_tag, 0) + 1
                continue
            proof_path = _find_matching_proof_path(
                title=item.title,
                orig=item.orig,
                aliases=item.aliases,
                platform=item.platform,
                files=tcheck.files,
            )
            incoming_pool.append(
                _format_pool_candidate(
                    cand,
                    today_iso=today_iso,
                    boxset_proof=proof_path,
                    resolved_torrent_url=resolved_url,
                    size_bytes_override=tcheck.total_bytes,
                )
            )
    elif boxset_raw:
        reject_summary["boxset_unprobed"] = reject_summary.get("boxset_unprobed", 0) + len(boxset_raw)

    # Monotonic static union with existing record's candidates (never losing valid older hashes!)
    existing_cands = list((existing_record or {}).get("candidates") or [])
    combined = merge_candidate_lists(existing_cands, incoming_pool, today_iso=today_iso)

    # Re-apply universal-bad gates over the combined union (prunes newly blacklisted or bad historical rows)
    strict_refs = build_strict_ref_titles(
        title=item.title,
        orig=item.orig,
        aliases=item.aliases,
        platform=item.platform,
    )
    franchise_heads, _ = extract_franchise_and_subtitles(
        title=item.title, orig=item.orig, aliases=item.aliases
    )

    clean_pool: list[dict[str, Any]] = []
    for c in combined:
        ok, rej = _candidate_passes_universal_gates(
            c,
            item=item,
            strict_refs=strict_refs,
            franchise_heads=franchise_heads,
            banned=banned,
            sibling_tv_after=sibling_tv_after,
        )
        if ok:
            clean_pool.append(c)
        else:
            reject_summary[f"pruned_{rej}"] = reject_summary.get(f"pruned_{rej}", 0) + 1

    final_pool = select_full_pool_candidates(clean_pool, max_candidates=max_candidates)
    base_rec["candidates"] = final_pool
    if probes_used > 0:
        base_rec["boxset_probes"] = probes_used

    # Preserve existing verified Bilibili/YouTube `web_sources` monotonically across BT tracker syncs!
    prev_webs = list((existing_record or {}).get("web_sources") or [])
    if prev_webs:
        base_rec["web_sources"] = prev_webs

    if final_pool or prev_webs:
        base_rec["status"] = "ok"
    else:
        base_rec["status"] = "missing"
        if reject_summary:
            audit_notes.append("all_candidates_rejected_by_gates")
        else:
            audit_notes.append("no_tracker_hits")

    if tracker_errors and base_rec["status"] != "ok":
        err_str = ",".join(f"{k}={v}" for k, v in sorted(tracker_errors.items()))
        audit_notes.append(f"tracker_degraded:{err_str}")

    base_rec["audit_notes"] = audit_notes
    base_rec["reject_summary"] = reject_summary
    return apply_overrides_to_record(base_rec, ov, max_candidates=max_candidates)


# ---------------------------------------------------------------------------
# Offline Deterministic Manifest Auditor (<200ms, ZERO network)
# ---------------------------------------------------------------------------

@dataclass
class VerificationIssue:
    severity: str  # "ERROR" | "WARNING"
    code: str
    item_id: str
    shard: str
    message: str


@dataclass
class VerificationReport:
    errors: list[VerificationIssue] = field(default_factory=list)
    warnings: list[VerificationIssue] = field(default_factory=list)
    stats: dict[str, Any] = field(default_factory=dict)
    elapsed_ms: int = 0

    @property
    def ok(self) -> bool:
        return len(self.errors) == 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "elapsed_ms": self.elapsed_ms,
            "error_count": len(self.errors),
            "warning_count": len(self.warnings),
            "stats": self.stats,
            "errors": [vars(e) for e in self.errors],
            "warnings": [vars(w) for w in self.warnings],
        }


def _titles_seem_related(
    rec_a: dict[str, Any],
    rec_b: dict[str, Any],
    torrent_title: str,
    *,
    other_torrent_title: str = "",
    catalog_by_id: dict[str, CatalogItem] | None = None,
) -> bool:
    combo_t = f"{torrent_title or ''} {other_torrent_title or ''}"
    if _BOXSET_RE.search(combo_t):
        return True
    # Explicit double-feature / crossover / anthology packs joining multiple works (`&`, `+`, `×`, `vs`, `Pack`)
    if re.search(
        r"(?:\s(?:&|&amp;|\+)\s|×|[\s.]vs\.?[\s.]|\brumic\s+world\b|\banthology\b|\bdouble\s+feature\b|\b2\s*in\s*1\b"
        r"|\b\d+\s+short\s+films?\b|\b(?:movies?|promo)\s+pack\b|\banime\s*\(\d{4}\s*[-~]\s*\d{4}\)|\b\d+\s*[话話集]\s*\+\s*\d+\s*[话話集])",
        combo_t,
        re.I,
    ):
        return True
    # Same exact torrent listing explicitly combining >=2 distinct works (comma movie list, dual brackets, or dual CJK+Latin pair)
    same_listing = bool(torrent_title and (not other_torrent_title or torrent_title == other_torrent_title))
    if same_listing:
        if len(re.findall(r",[\s_]+[A-Za-z]", torrent_title)) >= 2:
            return True
        # Dual-work slash pack where BOTH sides contain distinct CJK + Latin names (e.g. `REDLINE 红线 / TAILENDERS 吊车尾`)
        slash_parts = [p.strip() for p in re.split(r"\s*/\s*", torrent_title) if p.strip()]
        if len(slash_parts) == 2 and all(len(cjk_chars(p)) >= 2 and len(latin_tokens(p)) >= 1 for p in slash_parts):
            c0, c1 = cjk_chars(slash_parts[0]), cjk_chars(slash_parts[1])
            if not (set(c0) & set(c1)):
                return True
        # Dual-work bracketed spinoff BD (e.g. `[DBD-Raws][little busters][库特wafter]`)
        title_brs = [
            b.strip() for b in re.findall(r"[\[【]([^\]】]{3,40})[\]】]", torrent_title)
            if not re.search(r"raws|rip|1080|720|hevc|flac|mkv|mp4|10bit|aac|sub|chs|cht|fin|sp", b, re.I)
        ]
        if len(title_brs) >= 2:
            # Verify two separate title brackets correspond to rec_a and rec_b respectively
            a_hit = any(
                (cjk_chars(rec_a.get("title", ""))[:3] in cjk_chars(b) if len(cjk_chars(rec_a.get("title", ""))) >= 3 else False)
                or bool(set(latin_tokens(rec_a.get("title", ""))) & set(latin_tokens(b)))
                for b in title_brs
            )
            b_hit = any(
                (cjk_chars(rec_b.get("title", ""))[:3] in cjk_chars(b) if len(cjk_chars(rec_b.get("title", ""))) >= 3 else False)
                or bool(set(latin_tokens(rec_b.get("title", ""))) & set(latin_tokens(b)))
                for b in title_brs
            )
            if a_hit and b_hit:
                return True

    def _all_text(rec: dict[str, Any]) -> str:
        iid = str(rec.get("id") or "")
        cat = catalog_by_id.get(iid) if catalog_by_id else None
        aliases = " ".join(cat.aliases) if cat is not None else ""
        return f"{rec.get('title', '')} {rec.get('orig', '')} {aliases}"

    txt_a = _all_text(rec_a)
    txt_b = _all_text(rec_b)
    cjk_a = cjk_chars(txt_a)
    cjk_b = cjk_chars(txt_b)
    if len(cjk_a) >= 2 and len(cjk_b) >= 2:
        if cjk_a[:2] == cjk_b[:2]:
            return True
        bigrams_a = {cjk_a[i : i + 2] for i in range(len(cjk_a) - 1)}
        bigrams_b = {cjk_b[i : i + 2] for i in range(len(cjk_b) - 1)}
        if len(bigrams_a & bigrams_b) >= 2:
            return True
    lat_a = {t for t in latin_tokens(txt_a) if len(t) >= 3}
    lat_b = {t for t in latin_tokens(txt_b) if len(t) >= 3}
    if lat_a & lat_b:
        return True
    return False


def verify_manifest(
    manifest_dir: Path,
    *,
    shards_dir: Path | None = None,
    today: _dt.date | None = None,
    catalog_by_id: dict[str, CatalogItem] | None = None,
) -> VerificationReport:
    """Offline deterministic quality-gate auditor for EVERY v2 full-pool record & candidate."""
    t0 = time.perf_counter()
    ref_today = today or _dt.date.today()
    today_iso = ref_today.isoformat()
    mdir = Path(manifest_dir)
    target_shards_dir = Path(shards_dir) if shards_dir is not None else (mdir / "shards")
    overrides = load_overrides(mdir / "overrides.json")

    report = VerificationReport()
    seen_ids: dict[str, str] = {}
    hash_owners: dict[str, list[tuple[dict[str, Any], str, str]]] = {}
    sibling_map = build_sibling_tv_cutoff_map(list(catalog_by_id.values())) if catalog_by_id else {}

    stats: dict[str, Any] = {
        "shard_files": 0,
        "total_items": 0,
        "ok": 0,
        "missing": 0,
        "unaired": 0,
        "total_candidates": 0,
        "total_web_sources": 0,
        "total_bilibili_sources": 0,
        "total_youtube_sources": 0,
        "ok_with_bt": 0,
        "ok_with_web": 0,
        "ok_with_bilibili": 0,
        "ok_with_youtube": 0,
        "ok_with_bt_and_web": 0,
        "ok_with_free_web": 0,
        "ok_with_5plus": 0,
        "ok_with_10plus": 0,
        "ok_with_pack": 0,
        "ok_with_zh": 0,
        "ok_with_seeders": 0,
        "boxset_probes_total": 0,
        "tracker_degraded_items": 0,
        "bt_candidates_with_files": 0,
        "bt_mapped_files_total": 0,
        "web_sources_with_ep_map": 0,
        "web_mapped_episodes_total": 0,
    }

    def _err(code: str, iid: str, shard: str, msg: str) -> None:
        report.errors.append(VerificationIssue("ERROR", code, iid, shard, msg))

    def _warn(code: str, iid: str, shard: str, msg: str) -> None:
        report.warnings.append(VerificationIssue("WARNING", code, iid, shard, msg))

    for sp in iter_shard_files(target_shards_dir):
        stats["shard_files"] += 1
        sname = sp.stem
        prev_sort_key: tuple[int, str] | None = None

        with open(sp, "rt", encoding="utf-8") as fh:
            for line_no, raw_line in enumerate(fh, 1):
                s = raw_line.strip()
                if not s:
                    continue
                try:
                    rec = json.loads(s)
                except json.JSONDecodeError as exc:
                    _err("invalid_json", f"line:{line_no}", sname, f"JSON parse error: {exc}")
                    continue
                if not isinstance(rec, dict):
                    _err("invalid_record_type", f"line:{line_no}", sname, "Record must be JSON object")
                    continue

                iid = str(rec.get("id") or "").strip()
                if not iid:
                    _err("missing_id", f"line:{line_no}", sname, "Missing required `id`")
                    continue

                stats["total_items"] += 1
                stats["boxset_probes_total"] += int(rec.get("boxset_probes") or 0)

                if rec.get("schema_version") not in SUPPORTED_SCHEMA_VERSIONS:
                    _err("bad_schema_version", iid, sname, f"Expected schema_version in {sorted(SUPPORTED_SCHEMA_VERSIONS)}, got {rec.get('schema_version')!r}")
                for req_key in ("title", "platform", "status", "checked_at", "candidates"):
                    if req_key not in rec:
                        _err("missing_field", iid, sname, f"Missing required field `{req_key}`")

                if iid in seen_ids:
                    _err("duplicate_id", iid, sname, f"Duplicate id also present in shard `{seen_ids[iid]}`")
                else:
                    seen_ids[iid] = sname

                cur_key = (parse_bgm_id(iid), iid)
                if prev_sort_key is not None and cur_key <= prev_sort_key:
                    _err("unsorted_shard", iid, sname, f"Record out of sort order after `{prev_sort_key[1]}`")
                prev_sort_key = cur_key

                expected_shard = shard_name_for_item(rec.get("year"), str(rec.get("date") or ""))
                if expected_shard != sname:
                    _err("wrong_shard", iid, sname, f"Item belongs in shard `{expected_shard}`, found in `{sname}`")

                status = str(rec.get("status") or "")
                if status not in VALID_STATUSES:
                    _err("invalid_status", iid, sname, f"Unknown status `{status}`")
                    continue
                stats[status] += 1

                cands = rec.get("candidates")
                if not isinstance(cands, list):
                    _err("invalid_candidates_type", iid, sname, "`candidates` must be a list")
                    continue

                raw_webs = rec.get("web_sources")
                if raw_webs is not None and not isinstance(raw_webs, list):
                    _err("invalid_web_sources_type", iid, sname, "`web_sources` must be a list when present")
                    continue
                webs: list[Any] = raw_webs if isinstance(raw_webs, list) else []

                if rec.get("tracker_errors"):
                    stats["tracker_degraded_items"] += 1
                    _warn("tracker_degraded", iid, sname, f"Tracker errors during sync: {rec.get('tracker_errors')}")

                item_date = str(rec.get("date") or "").strip()
                item_year = rec.get("year") if isinstance(rec.get("year"), int) else None
                checked_date = str(rec.get("checked_at") or "")[:10]
                dt_item = parse_iso_date(item_date)
                dt_checked = parse_iso_date(checked_date)

                if catalog_by_id and iid in catalog_by_id:
                    cat_it = catalog_by_id[iid]
                    if is_unaired(cat_it, today=ref_today) and status != "unaired":
                        _err("unaired_leak_catalog", iid, sname, f"Catalog marks item unaired (date={cat_it.date}), but status={status}")

                if dt_item is not None:
                    if dt_item > ref_today and status != "unaired":
                        _err("unaired_leak", iid, sname, f"Item date {item_date} > today {today_iso}, but status={status}")
                    elif dt_checked is not None and dt_item > dt_checked and status != "unaired":
                        _err("unaired_leak_at_check", iid, sname, f"Item date {item_date} > checked_at {checked_date}, but status={status}")
                elif item_year is not None and item_year > ref_today.year and status != "unaired":
                    _err("unaired_leak_year", iid, sname, f"Item year {item_year} > {ref_today.year}, but status={status}")

                if status == "unaired":
                    if cands:
                        _err("unaired_has_candidates", iid, sname, f"Unaired item must have empty candidates, got {len(cands)}")
                    if webs:
                        _err("unaired_has_web_sources", iid, sname, f"Unaired item must have empty web_sources, got {len(webs)}")
                    continue
                if status == "missing":
                    if cands:
                        _err("missing_has_candidates", iid, sname, f"Missing item must have empty candidates, got {len(cands)}")
                    if webs:
                        _err("missing_has_web_sources", iid, sname, f"Missing item must have empty web_sources, got {len(webs)}")
                    continue
                if status == "ok" and len(cands) < 1 and len(webs) < 1:
                    _err("ok_empty_candidates", iid, sname, "Status `ok` requires >= 1 BT candidate or web source")
                    continue

                if cands:
                    stats["ok_with_bt"] += 1
                if webs:
                    stats["ok_with_web"] += 1
                if cands and webs:
                    stats["ok_with_bt_and_web"] += 1
                if any(isinstance(w, dict) and w.get("platform") == "bilibili" for w in webs):
                    stats["ok_with_bilibili"] += 1
                if any(isinstance(w, dict) and w.get("platform") == "youtube" for w in webs):
                    stats["ok_with_youtube"] += 1
                if any(isinstance(w, dict) and w.get("access_tier") in ("free_public", "free_geo_restricted") for w in webs):
                    stats["ok_with_free_web"] += 1

                if len(cands) >= 5:
                    stats["ok_with_5plus"] += 1
                if len(cands) >= 10:
                    stats["ok_with_10plus"] += 1
                if any(bool((c.get("meta") or {}).get("is_pack")) for c in cands if isinstance(c, dict)):
                    stats["ok_with_pack"] += 1
                if any(bool((c.get("meta") or {}).get("has_zh")) for c in cands if isinstance(c, dict)):
                    stats["ok_with_zh"] += 1
                if any(int(c.get("seeders") or 0) > 0 for c in cands if isinstance(c, dict)):
                    stats["ok_with_seeders"] += 1

                # Validate Bilibili / YouTube `web_sources`
                seen_web_keys: set[tuple[str, str]] = set()
                for w_idx, ws in enumerate(webs):
                    if not isinstance(ws, dict):
                        _err("invalid_web_source_obj", iid, sname, f"web_sources[{w_idx}] must be dict")
                        continue
                    stats["total_web_sources"] += 1
                    wplat = str(ws.get("platform") or "").strip().lower()
                    wkind = str(ws.get("kind") or "").strip()
                    wacc = str(ws.get("access_tier") or "").strip()
                    wkey = str(ws.get("source_key") or "").strip()
                    wurl = str(ws.get("url") or "").strip()

                    if wplat not in VALID_WEB_PLATFORMS:
                        _err("invalid_web_platform", iid, sname, f"web_sources[{w_idx}] invalid platform `{wplat}`")
                    elif wplat == "bilibili":
                        stats["total_bilibili_sources"] += 1
                    elif wplat == "youtube":
                        stats["total_youtube_sources"] += 1

                    if wkind not in VALID_WEB_KINDS:
                        _err("invalid_web_kind", iid, sname, f"web_sources[{w_idx}] invalid kind `{wkind}`")
                    if wacc not in VALID_WEB_ACCESS_TIERS:
                        _err("invalid_web_access_tier", iid, sname, f"web_sources[{w_idx}] invalid access_tier `{wacc}`")
                    if not wkey:
                        _err("missing_web_source_key", iid, sname, f"web_sources[{w_idx}] missing source_key")
                    else:
                        wk_pair = (wplat, wkey)
                        if wk_pair in seen_web_keys:
                            _err("duplicate_web_source_key", iid, sname, f"Duplicate web source_key `{wplat}:{wkey}` inside item")
                        seen_web_keys.add(wk_pair)
                        if overrides.is_web_blacklisted(iid, wkey):
                            _err("blacklisted_web_key_present", iid, sname, f"Blacklisted web source_key `{wkey}` present")

                    if wplat == "bilibili" and not re.match(r"^https://(?:www\.|m\.)?(?:bilibili\.com|b23\.tv)/", wurl):
                        _err("invalid_web_url", iid, sname, f"web_sources[{w_idx}] non-Bilibili URL `{wurl[:80]}`")
                    elif wplat == "youtube" and not re.match(r"^https://(?:www\.|m\.)?(?:youtube\.com|youtu\.be)/", wurl):
                        _err("invalid_web_url", iid, sname, f"web_sources[{w_idx}] non-YouTube URL `{wurl[:80]}`")

                    segs = ws.get("segments")
                    segs_ok = isinstance(segs, list) and len(segs) >= 1
                    if segs_ok:
                        for seg in segs:
                            if not (isinstance(seg, list) and len(seg) == 2 and isinstance(seg[0], str) and seg[0].startswith("https://") and isinstance(seg[1], list) and len(seg[1]) >= 1):
                                segs_ok = False
                                break
                            for rng in seg[1]:
                                if not (isinstance(rng, list) and len(rng) == 2 and isinstance(rng[0], (int, float)) and isinstance(rng[1], (int, float)) and 0 <= rng[0] <= rng[1]):
                                    segs_ok = False
                                    break
                            if not segs_ok:
                                break
                    if not segs_ok:
                        _err("invalid_web_segments", iid, sname, f"web_sources[{w_idx}] malformed segments structure")

                    # Schema v4: Validate optional explicit per-episode `ep_map`
                    ep_map = ws.get("ep_map")
                    if ep_map is not None:
                        if not isinstance(ep_map, dict):
                            _err("invalid_web_ep_map", iid, sname, f"web_sources[{w_idx}] ep_map must be dict")
                        elif ep_map:
                            stats["web_sources_with_ep_map"] += 1
                            ep_ok = True
                            for ek, eobj in ep_map.items():
                                if not VALID_EP_KEY_RE.match(str(ek)) or not isinstance(eobj, dict):
                                    ep_ok = False
                                    break
                                eu = str(eobj.get("url") or "")
                                if wplat == "bilibili" and not re.match(r"^https://(?:www\.|m\.)?(?:bilibili\.com|b23\.tv)/", eu):
                                    ep_ok = False
                                    break
                                if wplat == "youtube" and not re.match(r"^https://(?:www\.|m\.)?(?:youtube\.com|youtu\.be)/", eu):
                                    ep_ok = False
                                    break
                                eacc = str(eobj.get("access_tier") or wacc)
                                if eacc not in VALID_WEB_ACCESS_TIERS:
                                    ep_ok = False
                                    break
                                erngs = eobj.get("ranges")
                                if not (isinstance(erngs, list) and len(erngs) >= 1):
                                    ep_ok = False
                                    break
                                for rng in erngs:
                                    if not (isinstance(rng, list) and len(rng) == 2 and isinstance(rng[0], (int, float)) and isinstance(rng[1], (int, float)) and 0 <= rng[0] <= rng[1]):
                                        ep_ok = False
                                        break
                                if not ep_ok:
                                    break
                                stats["web_mapped_episodes_total"] += 1
                            if not ep_ok:
                                _err("invalid_web_ep_map", iid, sname, f"web_sources[{w_idx}] malformed ep_map entry")

                if not cands:
                    continue

                # Prepare authentic item references for offline re-check
                cat_it = catalog_by_id.get(iid) if catalog_by_id else None
                if cat_it is not None:
                    item_aliases = cat_it.aliases
                else:
                    q_obj = rec.get("queries") if isinstance(rec.get("queries"), dict) else {}
                    item_aliases = tuple(
                        str(v).strip()
                        for v in (q_obj.get("global"), q_obj.get("global_core"))
                        if v and str(v).strip()
                    )
                strict_refs = build_strict_ref_titles(
                    title=str(rec.get("title") or ""),
                    orig=str(rec.get("orig") or ""),
                    aliases=item_aliases,
                    platform=str(rec.get("platform") or ""),
                )
                franchise_heads, _ = extract_franchise_and_subtitles(
                    title=str(rec.get("title") or ""),
                    orig=str(rec.get("orig") or ""),
                    aliases=item_aliases,
                )

                item_hashes: set[str] = set()
                is_nsfw = is_item_nsfw(cat_it) if cat_it is not None else is_item_nsfw(rec)
                plat_str = str(rec.get("platform") or "")
                sib_after = sibling_map.get(iid) or str(rec.get("sibling_tv_after") or "")

                for c_idx, cand in enumerate(cands):
                    if not isinstance(cand, dict):
                        _err("invalid_candidate_obj", iid, sname, f"candidates[{c_idx}] must be dict")
                        continue
                    stats["total_candidates"] += 1

                    ih = str(cand.get("info_hash") or "")
                    if not _HEX40_STRICT_RE.match(ih):
                        _err("invalid_info_hash", iid, sname, f"candidates[{c_idx}] invalid 40-hex lowercase info_hash `{ih}`")
                        continue
                    if ih in item_hashes:
                        _err("duplicate_info_hash", iid, sname, f"Duplicate info_hash `{ih}` inside item")
                    item_hashes.add(ih)

                    if overrides.is_blacklisted(iid, ih):
                        _err("blacklisted_hash_present", iid, sname, f"Blacklisted info_hash `{ih}` present in candidates")

                    magnet = str(cand.get("magnet") or "")
                    if magnet and (not magnet.startswith("magnet:?") or normalize_info_hash(magnet) != ih):
                        _err("magnet_hash_mismatch", iid, sname, f"candidates[{c_idx}] magnet does not match info_hash `{ih}`")

                    # Schema v4: Validate optional explicit BT `.torrent` per-episode `files`
                    c_files = cand.get("files")
                    if c_files is not None:
                        if not isinstance(c_files, list):
                            _err("invalid_bt_files", iid, sname, f"candidates[{c_idx}] files must be list")
                        elif c_files:
                            stats["bt_candidates_with_files"] += 1
                            f_ok = True
                            seen_f_keys: set[tuple[str, int]] = set()
                            for fe in c_files:
                                if not (
                                    isinstance(fe, list)
                                    and len(fe) == 4
                                    and isinstance(fe[0], str)
                                    and VALID_EP_KEY_RE.match(fe[0])
                                    and isinstance(fe[1], int)
                                    and fe[1] >= 0
                                    and isinstance(fe[2], str)
                                    and bool(fe[2].strip())
                                    and isinstance(fe[3], int)
                                    and fe[3] > 0
                                ):
                                    f_ok = False
                                    break
                                fk = (fe[0], fe[1])
                                if fk in seen_f_keys:
                                    f_ok = False
                                    break
                                seen_f_keys.add(fk)
                                stats["bt_mapped_files_total"] += 1
                            if not f_ok:
                                _err("invalid_bt_files", iid, sname, f"candidates[{c_idx}] malformed files entry")

                    stitle = str(cand.get("title") or "")
                    is_pinned = bool(cand.get("pinned"))

                    if not is_pinned:
                        for g_code, g_detail in check_candidate_universal_gates(
                            cand_title=stitle,
                            size_bytes=int(cand.get("size_bytes") or 0),
                            cand_published=str(cand.get("published") or ""),
                            anime_date=item_date,
                            anime_year=item_year,
                            platform=plat_str,
                            item_title=str(rec.get("title") or ""),
                            item_orig=str(rec.get("orig") or ""),
                            item_aliases=item_aliases,
                            sibling_tv_after=sib_after,
                            is_nsfw=is_nsfw,
                            first_only=False,
                        ):
                            _err(g_code, iid, sname, f"candidates[{c_idx}] failed offline gate: {g_detail}")

                        offline_rel = compute_title_relevance(
                            stitle, strict_refs, is_nsfw=is_nsfw, platform=plat_str
                        )
                        if offline_rel < MIN_RELEVANCE_VERIFIED:
                            proof = str(cand.get("boxset_proof") or "").strip()
                            head_rel = (
                                compute_title_relevance(stitle, franchise_heads, is_nsfw=is_nsfw, platform=plat_str)
                                if franchise_heads
                                else 0.0
                            )
                            fp_valid = False
                            if proof and head_rel >= 0.72:
                                f_ok2, _, fp_ok = verify_source_files_against_item(
                                    title=str(rec.get("title") or ""),
                                    orig=str(rec.get("orig") or ""),
                                    aliases=item_aliases,
                                    platform=plat_str,
                                    year=item_year,
                                    source_title=stitle,
                                    files=[{"path": proof, "size": 200_000_000, "extra": False}],
                                    needs_file_proof=True,
                                )
                                fp_valid = f_ok2 and fp_ok
                            if not fp_valid:
                                _err(
                                    "offline_relevance_failed",
                                    iid,
                                    sname,
                                    f"candidates[{c_idx}] failed offline relevance ({offline_rel}, head={head_rel}): {stitle[:64]}",
                                )

                    hash_owners.setdefault(ih, []).append((rec, sname, stitle))

    # Cross-item info_hash collision audit
    for ih, owners in hash_owners.items():
        if len(owners) <= 1:
            continue
        unique_ids = []
        seen_o = set()
        for orec, osname, otitle in owners:
            oid = str(orec.get("id") or "")
            if oid not in seen_o:
                seen_o.add(oid)
                unique_ids.append((orec, osname, otitle))
        if len(unique_ids) <= 1:
            continue

        anchor_rec, anchor_shard, anchor_title = unique_ids[0]
        unrelated_ids: list[str] = []
        for other_rec, _oshard, otitle in unique_ids[1:]:
            if not _titles_seem_related(
                anchor_rec,
                other_rec,
                anchor_title or otitle,
                other_torrent_title=otitle,
                catalog_by_id=catalog_by_id,
            ):
                unrelated_ids.append(str(other_rec.get("id") or ""))

        all_ids_str = ", ".join(str(r.get("id")) for r, _, _ in unique_ids[:6])
        if unrelated_ids:
            _err(
                "cross_item_hash_collision",
                str(anchor_rec.get("id")),
                anchor_shard,
                f"Identical info_hash `{ih[:12]}` assigned to unrelated items: [{all_ids_str}] ({anchor_title[:60]})",
            )
        else:
            _warn(
                "cross_item_shared_boxset",
                str(anchor_rec.get("id")),
                anchor_shard,
                f"Shared franchise/boxset info_hash `{ih[:12]}` across related items: [{all_ids_str}] ({anchor_title[:60]})",
            )

    bt_ok_cnt = int(stats["ok_with_bt"])
    stats["avg_candidates_per_ok"] = round(stats["total_candidates"] / bt_ok_cnt, 2) if bt_ok_cnt > 0 else 0.0
    report.stats = stats
    report.elapsed_ms = round((time.perf_counter() - t0) * 1000)
    return report
