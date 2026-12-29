# anime-index-bot

Standalone, open-source, low-cost full-catalog anime static magnet pool (`全表`, Schema v2) bot.

## Two-Table Architecture

1. **Table 1 — Public Full Pool (`全表`, this repo)**:
   - Low-cost static GitHub Actions maintenance over all 18,470 Bangumi works (`manifest/catalog.jsonl.gz`).
   - Collects **ample authentic magnet/BT candidates** per anime (packs + diverse groups, up to `--max-candidates 40`) across public trackers (Mikan RSS, DMHY HTML, Nyaa HTML, Sukebei HTML, AcgnX RSS).
   - **Zero premature selection or device bias**: keeps `seeders == 0` (cloud caches still hit ~80%), `MKV`/`HEVC`/`10bit`/`AV1`/`RMVB`, and all subtitle languages; rejects **ONLY universally bad/wrong releases** (unaired future works, wrong anime/season/chapter/format/era, live-action JAV, manga/novels, audio-only OST/FLAC, PC games/cracks, raw `BDMV`/`BDISO`/`DVDISO` disc dumps, `<10 MiB` stubs, `>120 GiB` / `>45 GiB` movie mega-dumps).
   - **Zero upfront `.torrent` downloads** on normal direct matches (optional `--boxset-probe` downloads at most 2 `.torrent` files ONLY when direct hits `< 2` and an ambiguous franchise boxset needs cryptographic file-list proof).
   - **Monotonic static union by `info_hash`**: periodic re-syncs preserve older valid hashes (`first_seen` / `last_seen`) while merging trackers & live seeder counts.
2. **Table 2 — Personal Optimized Table (`优化表`, downstream local self-use)**:
   - Cloned/derived from `dist/anime_pool.db`; lazily probes all candidates for a watched anime concurrently against the user's own local route (e.g. `torlink` / P2P / cloud cache) and collapses that anime to 1 verified fastest magnet.

## Highlights

- **100% Public & Zero Private Credentials**: Pure Python 3.10+ stdlib + `httpx`, zero heavy dependencies.
- **100% General Rules (Zero Title Overfitting)**: Hard temporal physics guard, Traditional/Simplified/Shinjitai CJK folding, fraction-safe (`1/2`) queries, distinguishing title-number & subtitle preservation, symmetric season/chapter/format gates, per-host `TrackerRateLimiter`, and `< 200ms` zero-network offline `verify --strict`.
- **Deterministic Git-Friendly Shards + Compact SQLite**: Sorted one-line-per-anime JSONL inside `manifest/shards/<year>.jsonl`, human-curated `manifest/overrides.json` (pins & blacklists), and compact read-only `dist/anime_pool.db`.

## Installation

```bash
pip install -e .
```

## CLI Usage

```bash
# 1. Export read-only Bangumi anime.db -> compact manifest/catalog.jsonl.gz (standalone for CI)
anime-index export-catalog --db /path/to/anime.db --out manifest/catalog.jsonl.gz

# 2. Collect / monotonically update full pool (by IDs, year, recent days, sample, or CI shard)
anime-index sync --ids bgm:328609 bgm:400602
anime-index sync --year 2026 --aired-only --concurrency 3
anime-index sync --sample-stratified 60 --seed 20261228 --aired-only --concurrency 3
anime-index sync --shard 1/8 --concurrency 3

# 3. Run zero-network strict quality-gate audit over entire manifest (<200ms)
anime-index verify --strict --manifest-dir manifest

# 4. Compile verified manifest into compact SQLite release asset
anime-index compile --manifest-dir manifest --out dist/anime_pool.db

# 5. Generate human-reviewable Full-Pool audit & abundance report
anime-index report --manifest-dir manifest --out reports/audit_report.md
```

## Overrides (`manifest/overrides.json`)

```json
{
  "pins": {},
  "blacklist_hashes": [],
  "blacklist_by_item": {}
}
```

- `blacklist_hashes`: Globally banned 40-hex lowercase `info_hash`es.
- `blacklist_by_item`: Per-item banned `info_hash`es (`{"bgm:12345": ["..."]}`).
- `pins`: Human-curated pinned candidate dicts per `item_id`.

## Development & Tests

```bash
python -m unittest discover -s tests -v
```
