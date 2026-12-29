"""Human-reviewable Markdown audit & abundance report generator for Schema v2 Public Full Pool (`全表`)."""

from __future__ import annotations

import datetime as _dt
import statistics
from pathlib import Path
from typing import Any

from .catalog import parse_bgm_id
from .rules import format_size
from .store import iter_shard_files, load_all_manifest_records
from .verifier import VerificationReport, verify_manifest


def _md_esc(text: Any, max_len: int = 0) -> str:
    s = str(text or "").replace("|", "\\|").replace("\n", " ").replace("\r", " ").strip()
    if max_len > 0 and len(s) > max_len:
        s = s[: max_len - 1] + "…"
    return s


def _era_label(year: int | None, ref_year: int) -> str:
    if year is None:
        return "unknown"
    if year >= ref_year:
        return f"{ref_year}+"
    if year >= ref_year - 2:
        return f"{ref_year - 2}-{ref_year - 1}"
    if year >= 2015:
        return "2015-recent"
    if year >= 2000:
        return "2000-2014"
    return "pre2000"


def generate_audit_report(
    manifest_dir: Path,
    out_path: Path,
    *,
    verification: VerificationReport | None = None,
    today: _dt.date | None = None,
) -> Path:
    """Generate a thorough, human-reviewable Markdown audit & abundance report from v2 `manifest/shards/*.jsonl`."""
    mdir = Path(manifest_dir)
    ref_today = today or _dt.date.today()
    vrep = verification or verify_manifest(mdir, today=ref_today)
    all_recs = load_all_manifest_records(mdir / "shards")
    ordered = sorted(all_recs.values(), key=lambda r: (parse_bgm_id(str(r.get("id") or "")), str(r.get("id") or "")))

    ok_items = [r for r in ordered if r.get("status") == "ok"]
    missing_items = [r for r in ordered if r.get("status") == "missing"]
    unaired_items = [r for r in ordered if r.get("status") == "unaired"]
    aired_total = len(ok_items) + len(missing_items)

    def _pct(num: int, den: int) -> str:
        return f"{(100.0 * num / den):.1f}%" if den > 0 else "0.0%"

    cand_counts = [len(r.get("candidates") or []) for r in ok_items]
    total_cands = sum(cand_counts)
    avg_cands = (total_cands / len(ok_items)) if ok_items else 0.0
    med_cands = statistics.median(cand_counts) if cand_counts else 0.0
    max_cands = max(cand_counts) if cand_counts else 0
    with_5plus = sum(1 for n in cand_counts if n >= 5)
    with_10plus = sum(1 for n in cand_counts if n >= 10)
    with_pack = sum(1 for r in ok_items if any((c.get("meta") or {}).get("is_pack") for c in (r.get("candidates") or [])))
    with_zh = sum(1 for r in ok_items if any((c.get("meta") or {}).get("has_zh") for c in (r.get("candidates") or [])))
    with_seeded = sum(1 for r in ok_items if any(int(c.get("seeders") or 0) > 0 for c in (r.get("candidates") or [])))
    probes_total = int(vrep.stats.get("boxset_probes_total") or 0)
    shard_bytes = sum(p.stat().st_size for p in iter_shard_files(mdir / "shards"))
    bytes_per_item = (shard_bytes / len(ordered)) if ordered else 0.0
    est_18k_mb = (bytes_per_item * 18470) / (1024 * 1024)

    lines: list[str] = []
    verdict = "PASS" if vrep.ok else "FAIL"
    now_utc = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")

    lines.append(f"# Anime Index Bot (Schema v2 Full Pool) — Audit & Abundance Report ({verdict})")
    lines.append("")
    lines.append(f"- **Generated (UTC):** `{now_utc}`")
    lines.append(f"- **Offline Verifier Verdict:** **{verdict}** (`{len(vrep.errors)}` errors, `{len(vrep.warnings)}` warnings, audited in `{vrep.elapsed_ms} ms`)")
    lines.append(f"- **Manifest Directory:** `{mdir}` (`{vrep.stats.get('shard_files', 0)}` shards, `{shard_bytes / 1024:.1f} KiB` raw JSONL, ~`{est_18k_mb:.1f} MB` extrapolated for 18,470 works)")
    lines.append(f"- **Design Principle:** Public Full Pool (`全表`) — low-cost static collection of ample authentic magnets (no Top-3 truncation, no device/player bias; rejects universally bad/wrong items only; monotonically unioned by `info_hash`).")
    lines.append("")

    # 1. Executive Summary & Pool Abundance
    lines.append("## 1. Full-Pool Summary, Abundance & Low-Cost Metrics")
    lines.append("")
    lines.append("| Metric | Value | Ratio / Note |")
    lines.append("| :--- | ---: | :--- |")
    lines.append(f"| Total Indexed Records | {len(ordered)} | 100.0% |")
    lines.append(f"| Aired Records (excl. Unaired) | {aired_total} | {_pct(aired_total, len(ordered))} |")
    lines.append(f"| **Collected in Pool (`ok`)** | **{len(ok_items)}** | **{_pct(len(ok_items), aired_total)} of aired** |")
    lines.append(f"| Missing (`missing`) | {len(missing_items)} | {_pct(len(missing_items), aired_total)} of aired |")
    lines.append(f"| Unaired Skipped (`unaired`) | {len(unaired_items)} | {_pct(len(unaired_items), len(ordered))} of total (0 HTTP requests) |")
    lines.append(f"| **Total Authentic Magnets Collected** | **{total_cands}** | **avg `{avg_cands:.1f}` / median `{med_cands:.1f}` / max `{max_cands}` per `ok` anime** |")
    lines.append(f"| `ok` Anime w/ >= 5 Magnets | {with_5plus} / {len(ok_items)} | {_pct(with_5plus, len(ok_items))} |")
    lines.append(f"| `ok` Anime w/ >= 10 Magnets | {with_10plus} / {len(ok_items)} | {_pct(with_10plus, len(ok_items))} |")
    lines.append(f"| `ok` Anime w/ >= 1 Complete Batch/Pack | {with_pack} / {len(ok_items)} | {_pct(with_pack, len(ok_items))} |")
    lines.append(f"| `ok` Anime w/ Chinese Subtitles | {with_zh} / {len(ok_items)} | {_pct(with_zh, len(ok_items))} |")
    lines.append(f"| `ok` Anime w/ Live Seeders (>0) | {with_seeded} / {len(ok_items)} | {_pct(with_seeded, len(ok_items))} (note: `S=0` kept for Xunlei ~80% hit rate) |")
    lines.append(f"| Surgical `.torrent` Boxset Probes Used | {probes_total} | avg `{(probes_total / aired_total) if aired_total else 0.0:.2f}`/aired anime (vs ~8/anime in v1) |")
    lines.append(f"| Items w/ Tracker Errors (`tracker_degraded`) | {int(vrep.stats.get('tracker_degraded_items') or 0)} / {aired_total} | {_pct(int(vrep.stats.get('tracker_degraded_items') or 0), aired_total)} |")
    lines.append("")

    # 2. Stratified Breakdown
    lines.append("## 2. Stratified Coverage & Pool Depth Breakdown (Aired Items)")
    lines.append("")
    by_era: dict[str, dict[str, int]] = {}
    by_cat: dict[str, dict[str, int]] = {}
    for rec in ordered:
        st = str(rec.get("status") or "missing")
        if st == "unaired":
            continue
        era = _era_label(rec.get("year") if isinstance(rec.get("year"), int) else None, ref_today.year)
        cat = "NSFW" if rec.get("nsfw") else (str(rec.get("platform") or "") or "其他")
        cnt = len(rec.get("candidates") or [])
        for bucket, key in ((by_era, era), (by_cat, cat)):
            row = bucket.setdefault(key, {"aired": 0, "ok": 0, "missing": 0, "cands": 0})
            row["aired"] += 1
            row["cands"] += cnt
            if st in row:
                row[st] += 1

    lines.append("### By Era")
    lines.append("")
    lines.append("| Era | Aired | Pool `ok` | Missing | Coverage % | Total Magnets | Avg Magnets/`ok` |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for era_k in sorted(by_era.keys()):
        r = by_era[era_k]
        avg_e = f"{(r['cands'] / r['ok']):.1f}" if r["ok"] > 0 else "0.0"
        lines.append(f"| `{era_k}` | {r['aired']} | {r['ok']} | {r['missing']} | {_pct(r['ok'], r['aired'])} | {r['cands']} | {avg_e} |")
    lines.append("")

    lines.append("### By Platform / NSFW")
    lines.append("")
    lines.append("| Category | Aired | Pool `ok` | Missing | Coverage % | Total Magnets | Avg Magnets/`ok` |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: |")
    for cat_k in sorted(by_cat.keys()):
        r = by_cat[cat_k]
        avg_c2 = f"{(r['cands'] / r['ok']):.1f}" if r["ok"] > 0 else "0.0"
        lines.append(f"| `{_md_esc(cat_k)}` | {r['aired']} | {r['ok']} | {r['missing']} | {_pct(r['ok'], r['aired'])} | {r['cands']} | {avg_c2} |")
    lines.append("")

    # 3. Errors & Warnings
    lines.append("## 3. Quality-Gate Errors & Warnings")
    lines.append("")
    if vrep.errors:
        lines.append(f"### Hard Errors ({len(vrep.errors)})")
        lines.append("")
        lines.append("| Code | Item | Shard | Details |")
        lines.append("| :--- | :--- | :--- | :--- |")
        for err in vrep.errors:
            lines.append(f"| `{err.code}` | `{err.item_id}` | `{err.shard}` | {_md_esc(err.message, 120)} |")
        lines.append("")
    else:
        lines.append("- **Hard Errors:** `0` (All strict universal-bad & precision gates passed!)")
        lines.append("")

    if vrep.warnings:
        lines.append(f"### Warnings ({len(vrep.warnings)})")
        lines.append("")
        lines.append("| Flag | Item | Details |")
        lines.append("| :--- | :--- | :--- |")
        for w in vrep.warnings:
            lines.append(f"| `{w.code}` | `{w.item_id}` | {_md_esc(w.message, 120)} |")
        lines.append("")
    else:
        lines.append("- **Warnings:** `0`")
        lines.append("")

    # 4. Every Collected Item (`ok`)
    lines.append(f"## 4. Full-Pool Collected Items ({len(ok_items)} items, {total_cands} total magnets)")
    lines.append("")
    if ok_items:
        lines.append("| ID | Title | Year | Plat | Magnets | Packs | Zh | Max S | Top Representative Release (Size / Rel / Hash8) |")
        lines.append("| :--- | :--- | ---: | :--- | ---: | ---: | ---: | ---: | :--- |")
        for rec in ok_items:
            cands = rec.get("candidates") or []
            p0 = cands[0] if cands else {}
            packs = sum(1 for c in cands if (c.get("meta") or {}).get("is_pack"))
            zh_n = sum(1 for c in cands if (c.get("meta") or {}).get("has_zh"))
            max_s = max((int(c.get("seeders") or 0) for c in cands), default=0)
            yr = rec.get("year") if rec.get("year") is not None else "—"
            plat = f"{rec.get('platform') or '—'}{'*' if rec.get('nsfw') else ''}"
            proof_tag = " [boxset]" if p0.get("boxset_proof") else ""
            rep_str = (
                f"{format_size(int(p0.get('size_bytes') or 0)) or '—'} · rel={p0.get('relevance', 0)} · "
                f"`{str(p0.get('info_hash') or '')[:8]}`{proof_tag} — {_md_esc(p0.get('title'), 54)}"
            )
            lines.append(
                f"| `{rec.get('id')}` | {_md_esc(rec.get('title'), 26)} | {yr} | {_md_esc(plat)} | "
                f"**{len(cands)}** | {packs} | {zh_n} | {max_s} | {rep_str} |"
            )
        lines.append("")
    else:
        lines.append("_No collected items in manifest._")
        lines.append("")

    # 5. Missing Items
    lines.append(f"## 5. Missing Items ({len(missing_items)})")
    lines.append("")
    if missing_items:
        lines.append("| ID | Title | Year | Plat | Queries | Rejections | Audit Notes |")
        lines.append("| :--- | :--- | ---: | :--- | :--- | :--- | :--- |")
        for rec in missing_items:
            q = rec.get("queries") or {}
            q_str = f"zh=`{q.get('zh', '')}` / gl=`{q.get('global', '')}`"
            rej = rec.get("reject_summary") or {}
            rej_str = ", ".join(f"{k}={v}" for k, v in sorted(rej.items())) or "none"
            notes = ", ".join(rec.get("audit_notes") or []) or "—"
            lines.append(
                f"| `{rec.get('id')}` | {_md_esc(rec.get('title'), 26)} | {rec.get('year') or '—'} | "
                f"{_md_esc(rec.get('platform'))} | {_md_esc(q_str, 50)} | {_md_esc(rej_str, 55)} | {_md_esc(notes, 40)} |"
            )
        lines.append("")
    else:
        lines.append("_Zero missing items._")
        lines.append("")

    # 6. Unaired Items Summary
    lines.append(f"## 6. Unaired Items Skipped ({len(unaired_items)})")
    lines.append("")
    if unaired_items:
        shown = unaired_items[:50]
        lines.append("| ID | Title | Premiere Date | Platform |")
        lines.append("| :--- | :--- | :--- | :--- |")
        for rec in shown:
            lines.append(
                f"| `{rec.get('id')}` | {_md_esc(rec.get('title'), 36)} | `{rec.get('date') or rec.get('year') or 'TBA'}` | {_md_esc(rec.get('platform'))} |"
            )
        if len(unaired_items) > len(shown):
            lines.append(f"\n_...and {len(unaired_items) - len(shown)} additional unaired entries._")
        lines.append("")
    else:
        lines.append("_None._")
        lines.append("")

    out = Path(out_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("\n".join(lines), encoding="utf-8", newline="\n")
    return out
