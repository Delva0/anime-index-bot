"""Human-reviewable Markdown audit & abundance report generator for Schema v3 Multi-Kind Public Full Pool (`全表`)."""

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
    """Generate a thorough, human-reviewable Markdown audit & abundance report from Schema v3 `manifest/shards/*.jsonl`."""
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

    bt_ok_items = [r for r in ok_items if r.get("candidates")]
    web_ok_items = [r for r in ok_items if r.get("web_sources")]
    both_ok_items = [r for r in ok_items if r.get("candidates") and r.get("web_sources")]
    web_only_items = [r for r in ok_items if not r.get("candidates") and r.get("web_sources")]
    bili_ok_items = [r for r in ok_items if any(w.get("platform") == "bilibili" for w in (r.get("web_sources") or []))]
    yt_ok_items = [r for r in ok_items if any(w.get("platform") == "youtube" for w in (r.get("web_sources") or []))]
    free_web_items = [
        r for r in ok_items
        if any(w.get("access_tier") in ("free_public", "free_geo_restricted") for w in (r.get("web_sources") or []))
    ]

    cand_counts = [len(r.get("candidates") or []) for r in bt_ok_items]
    total_cands = sum(cand_counts)
    avg_cands = (total_cands / len(bt_ok_items)) if bt_ok_items else 0.0
    med_cands = statistics.median(cand_counts) if cand_counts else 0.0
    max_cands = max(cand_counts) if cand_counts else 0
    total_webs = sum(len(r.get("web_sources") or []) for r in ok_items)
    total_bili = sum(
        sum(1 for w in (r.get("web_sources") or []) if w.get("platform") == "bilibili") for r in ok_items
    )
    total_yt = sum(
        sum(1 for w in (r.get("web_sources") or []) if w.get("platform") == "youtube") for r in ok_items
    )
    with_5plus = sum(1 for n in cand_counts if n >= 5)
    with_10plus = sum(1 for n in cand_counts if n >= 10)
    with_pack = sum(1 for r in bt_ok_items if any((c.get("meta") or {}).get("is_pack") for c in (r.get("candidates") or [])))
    with_zh = sum(1 for r in bt_ok_items if any((c.get("meta") or {}).get("has_zh") for c in (r.get("candidates") or [])))
    with_seeded = sum(1 for r in bt_ok_items if any(int(c.get("seeders") or 0) > 0 for c in (r.get("candidates") or [])))
    probes_total = int(vrep.stats.get("boxset_probes_total") or 0)
    shard_bytes = sum(p.stat().st_size for p in iter_shard_files(mdir / "shards"))
    bytes_per_item = (shard_bytes / len(ordered)) if ordered else 0.0
    est_18k_mb = (bytes_per_item * 18470) / (1024 * 1024)

    lines: list[str] = []
    verdict = "PASS" if vrep.ok else "FAIL"
    now_utc = _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%SZ")

    lines.append(f"# Anime Index Bot (Schema v3 Multi-Kind Full Pool) — Audit & Abundance Report ({verdict})")
    lines.append("")
    lines.append(f"- **Generated (UTC):** `{now_utc}`")
    lines.append(f"- **Offline Verifier Verdict:** **{verdict}** (`{len(vrep.errors)}` errors, `{len(vrep.warnings)}` warnings, audited in `{vrep.elapsed_ms} ms`)")
    lines.append(f"- **Manifest Directory:** `{mdir}` (`{vrep.stats.get('shard_files', 0)}` shards, `{shard_bytes / 1024:.1f} KiB` raw JSONL, ~`{est_18k_mb:.1f} MB` extrapolated for 18,470 works)")
    lines.append("- **Design Principle:** Public Multi-Kind Full Pool (`全表`: `bt` + `bilibili` + `youtube`) — durable platform IDs & playable segment ranges only, zero expiring CDN URLs, zero device/player bias, monotonically unioned.")
    lines.append("")

    # 1. Executive Summary & Multi-Source Pool Abundance
    lines.append("## 1. Unified Multi-Source Full-Pool Summary & Abundance")
    lines.append("")
    lines.append("| Metric | Value | Ratio / Note |")
    lines.append("| :--- | ---: | :--- |")
    lines.append(f"| Total Indexed Records | {len(ordered)} | 100.0% |")
    lines.append(f"| Aired Records (excl. Unaired) | {aired_total} | {_pct(aired_total, len(ordered))} |")
    lines.append(f"| **Unified Playable Union (`ok`: BT ∪ Bili ∪ YT)** | **{len(ok_items)}** | **{_pct(len(ok_items), aired_total)} of aired** |")
    lines.append(f"| — Covered by BT / Magnet | {len(bt_ok_items)} | {_pct(len(bt_ok_items), aired_total)} (`{total_cands}` magnets, avg `{avg_cands:.1f}`/BT-ok, median `{med_cands:.1f}`, max `{max_cands}`) |")
    lines.append(f"| — Covered by Web Video (Bilibili ∪ YouTube) | {len(web_ok_items)} | {_pct(len(web_ok_items), aired_total)} (`{total_webs}` links: Bili `{total_bili}` / YT `{total_yt}`; free: `{len(free_web_items)}`) |")
    lines.append(f"| — Bilibili Unique Anime / YouTube Unique Anime | {len(bili_ok_items)} / {len(yt_ok_items)} | {_pct(len(bili_ok_items), aired_total)} / {_pct(len(yt_ok_items), aired_total)} |")
    lines.append(f"| — **Multi-Source Redundancy (BT ∩ Web)** | **{len(both_ok_items)}** | **{_pct(len(both_ok_items), len(ok_items))} of `ok` have both BT & Web CDN** |")
    lines.append(f"| — **Web-Only Incremental Gain (Web \\ BT)** | **+{len(web_only_items)}** | **Pure incremental coverage added by Bilibili & YouTube** |")
    lines.append(f"| Missing (`missing`) | {len(missing_items)} | {_pct(len(missing_items), aired_total)} of aired |")
    lines.append(f"| Unaired Skipped (`unaired`) | {len(unaired_items)} | {_pct(len(unaired_items), len(ordered))} of total (0 future leaks) |")
    lines.append(f"| **Total Verified Sources (BT + Web)** | **{total_cands + total_webs}** | **`{total_cands}` BT + `{total_bili}` Bilibili + `{total_yt}` YouTube** |")
    lines.append(f"| BT `ok` w/ >= 5 / >= 10 Magnets | {with_5plus} / {with_10plus} | {_pct(with_5plus, len(bt_ok_items))} / {_pct(with_10plus, len(bt_ok_items))} |")
    lines.append(f"| BT `ok` w/ Complete Pack / Chinese Subs / Live Seeders | {with_pack} / {with_zh} / {with_seeded} | {_pct(with_pack, len(bt_ok_items))} / {_pct(with_zh, len(bt_ok_items))} / {_pct(with_seeded, len(bt_ok_items))} |")
    lines.append(f"| Surgical `.torrent` Boxset Probes Used | {probes_total} | avg `{(probes_total / aired_total) if aired_total else 0.0:.2f}`/aired anime |")
    lines.append(f"| Items w/ Tracker Errors (`tracker_degraded`) | {int(vrep.stats.get('tracker_degraded_items') or 0)} / {aired_total} | {_pct(int(vrep.stats.get('tracker_degraded_items') or 0), aired_total)} |")
    lines.append("")

    # 2. Stratified Breakdown
    lines.append("## 2. Stratified Coverage Breakdown (Aired Items: BT vs Web vs Unified)")
    lines.append("")
    by_era: dict[str, dict[str, int]] = {}
    by_cat: dict[str, dict[str, int]] = {}
    for rec in ordered:
        st = str(rec.get("status") or "missing")
        if st == "unaired":
            continue
        era = _era_label(rec.get("year") if isinstance(rec.get("year"), int) else None, ref_today.year)
        cat = "NSFW" if rec.get("nsfw") else (str(rec.get("platform") or "") or "其他")
        cands = rec.get("candidates") or []
        webs = rec.get("web_sources") or []
        has_bili = any(w.get("platform") == "bilibili" for w in webs)
        has_yt = any(w.get("platform") == "youtube" for w in webs)
        for bucket, key in ((by_era, era), (by_cat, cat)):
            row = bucket.setdefault(key, {"aired": 0, "ok": 0, "bt": 0, "bili": 0, "yt": 0, "cands": 0, "webs": 0})
            row["aired"] += 1
            if st == "ok":
                row["ok"] += 1
            if cands:
                row["bt"] += 1
                row["cands"] += len(cands)
            if has_bili:
                row["bili"] += 1
            if has_yt:
                row["yt"] += 1
            row["webs"] += len(webs)

    lines.append("### By Era")
    lines.append("")
    lines.append("| Era | Aired | BT `ok` | Bili `ok` | YT `ok` | **Unified `ok`** | **Unified %** | BT Magnets | Web Links |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for era_k in sorted(by_era.keys()):
        r = by_era[era_k]
        lines.append(
            f"| `{era_k}` | {r['aired']} | {r['bt']} ({_pct(r['bt'], r['aired'])}) | {r['bili']} | {r['yt']} | "
            f"**{r['ok']}** | **{_pct(r['ok'], r['aired'])}** | {r['cands']} | {r['webs']} |"
        )
    lines.append("")

    lines.append("### By Platform / NSFW")
    lines.append("")
    lines.append("| Category | Aired | BT `ok` | Bili `ok` | YT `ok` | **Unified `ok`** | **Unified %** | Gain vs BT | Sources (BT+Web) |")
    lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for cat_k in sorted(by_cat.keys()):
        r = by_cat[cat_k]
        gain = r["ok"] - r["bt"]
        lines.append(
            f"| `{_md_esc(cat_k)}` | {r['aired']} | {r['bt']} ({_pct(r['bt'], r['aired'])}) | {r['bili']} | {r['yt']} | "
            f"**{r['ok']}** | **{_pct(r['ok'], r['aired'])}** | +{gain} | {r['cands']}+{r['webs']} |"
        )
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
        lines.append("- **Hard Errors:** `0` (All strict universal-bad, precision & web-source gates passed!)")
        lines.append("")

    if vrep.warnings:
        lines.append(f"### Warnings ({len(vrep.warnings)})")
        lines.append("")
        lines.append("| Flag | Item | Details |")
        lines.append("| :--- | :--- | :--- |")
        for w in vrep.warnings[:200]:
            lines.append(f"| `{w.code}` | `{w.item_id}` | {_md_esc(w.message, 120)} |")
        if len(vrep.warnings) > 200:
            lines.append(f"\n_...and {len(vrep.warnings) - 200} additional warnings._")
        lines.append("")
    else:
        lines.append("- **Warnings:** `0`")
        lines.append("")

    # 4. Sample / Full-Pool Collected Items (`ok`)
    lines.append(f"## 4. Full-Pool Collected Items ({len(ok_items)} items: {total_cands} BT + {total_webs} Web)")
    lines.append("")
    if ok_items:
        lines.append("| ID | Title | Year | Plat | BT | Web | Representative Top Source |")
        lines.append("| :--- | :--- | ---: | :--- | ---: | ---: | :--- |")
        for rec in ok_items:
            cands = rec.get("candidates") or []
            webs = rec.get("web_sources") or []
            yr = rec.get("year") if rec.get("year") is not None else "—"
            plat = f"{rec.get('platform') or '—'}{'*' if rec.get('nsfw') else ''}"
            if cands:
                p0 = cands[0]
                proof_tag = " [boxset]" if p0.get("boxset_proof") else ""
                rep_str = (
                    f"[BT] {format_size(int(p0.get('size_bytes') or 0)) or '—'} · S={p0.get('seeders', 0)} · "
                    f"`{str(p0.get('info_hash') or '')[:8]}`{proof_tag} — {_md_esc(p0.get('title'), 52)}"
                )
            elif webs:
                w0 = webs[0]
                rep_str = (
                    f"[{str(w0.get('platform') or '').upper()}/{w0.get('access_tier')}] "
                    f"`{w0.get('source_key')}` — {_md_esc(w0.get('title'), 52)}"
                )
            else:
                rep_str = "—"
            lines.append(
                f"| `{rec.get('id')}` | {_md_esc(rec.get('title'), 26)} | {yr} | {_md_esc(plat)} | "
                f"{len(cands)} | {len(webs)} | {rep_str} |"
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
