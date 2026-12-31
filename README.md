# anime-index-bot

Standalone, open-source, low-cost full-catalog anime multi-kind static source pool (`全表`, Schema v3: **BitTorrent + Bilibili + YouTube**).

## Two-Table Architecture

1. **Table 1 — Public Multi-Kind Full Pool (`全表`, this repo)**:
   - Low-cost static maintenance over all **18,470 Bangumi works** (`manifest/catalog.jsonl.gz`) storing ONLY durable, portable platform IDs & playable segment descriptors (zero expiring CDN URLs, zero private credentials):
     - **BitTorrent / Magnet (`candidates`)**: Ample authentic packs & groups (up to `--max-candidates 40`) across Mikan, DMHY, Nyaa, Sukebei, AcgnX, monotonically unioned by `info_hash`.
     - **Bilibili & YouTube (`web_sources`)**: Verified official PGC seasons, YouTube playlists, single/multi-P UGC uploads, and trimmed segment ranges `[[url, [[start, end], ...]], ...]`, monotonically unioned by `(platform, source_key)`.
   - **Zero premature selection or device bias**: keeps `seeders == 0` (cloud caches still hit ~80%), `MKV`/`HEVC`/`10bit`/`AV1`/`RMVB`, and multi-source redundancy (`bt` + `bilibili` + `youtube`); rejects ONLY universally bad/wrong releases and strictly skips `unaired` works (`0` future leaks).
2. **Table 2 — Personal Optimized Table (`优化表`, downstream local consumer)**:
   - Reads from compiled `dist/anime_pool.db` (`items`, `candidates`, `web_sources`, and unified `all_sources` SQL view); lazily resolves BT magnets via local route (`torlink`) or direct HTTP streams for Bilibili/YouTube on demand.

## Highlights

- **100% Public & Zero Private Credentials**: Pure Python 3.10+ stdlib + `httpx`, zero heavy dependencies.
- **100% General Rules (Zero Title Overfitting)**: Strict temporal physics guard, Traditional/Simplified/Shinjitai CJK folding, fraction-safe (`1/2`) queries, distinguishing title-number & subtitle preservation, symmetric season/chapter/format gates, per-host `TrackerRateLimiter`, and strict offline `verify --strict` across both BT magnets and Bilibili/YouTube segment structures.
- **Deterministic Git-Friendly Shards + Compact SQLite**: Sorted one-line-per-anime JSONL inside `manifest/shards/<year>.jsonl`, human-curated `manifest/overrides.json` (BT & web pins/blacklists), and compact read-only `dist/anime_pool.db`.

## Installation

```bash
pip install -e .
```

## CLI Usage

```bash
# 1. Export read-only Bangumi anime.db -> compact manifest/catalog.jsonl.gz (standalone for CI)
anime-index export-catalog --db /path/to/anime.db --out manifest/catalog.jsonl.gz

# 2. Collect / monotonically update BT magnet pool (preserves existing web_sources)
anime-index sync --ids bgm:328609 bgm:400602
anime-index sync --year 2026 --aired-only --concurrency 4
anime-index sync --shard 1/20 --concurrency 4

# 3. Monotonically import verified Bilibili / YouTube sources (video_links.db or JSON)
anime-index import-web --manifest-dir manifest --source /path/to/video_links.db

# 4. Run zero-network strict quality-gate audit over entire multi-kind manifest
anime-index verify --strict --manifest-dir manifest

# 5. Compile verified manifest into unified SQLite release asset (candidates + web_sources + all_sources view)
anime-index compile --manifest-dir manifest --out dist/anime_pool.db

# 6. Generate human-reviewable Unified Full-Pool audit & abundance report
anime-index report --manifest-dir manifest --out reports/audit_report.md
```

## Overrides (`manifest/overrides.json`)

```json
{
  "pins": {},
  "blacklist_hashes": [],
  "blacklist_by_item": {},
  "blacklist_web_keys": [],
  "blacklist_web_by_item": {}
}
```

## Development & Tests

```bash
python -m unittest discover -s tests -v
```
