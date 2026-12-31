"""Standalone, low-cost full-catalog anime multi-source & per-episode pool bot (Schema v4).

Architecture (2-Table Design):
  1. Public Full Pool (`全表`, this repo): Low-cost static maintenance of ample authentic sources
     AND explicit per-episode / per-file pointers across all Bangumi Japanese anime:
       - Authoritative Bangumi episode catalog (`manifest/catalog_episodes.jsonl.gz`)
       - BitTorrent / Magnet (`candidates`, monotonically unioned by `info_hash`, with verified
         per-episode `.torrent` file pointers `files: [[ep_key, file_index, path_in_bt, size_bytes], ...]`)
       - Official & UGC Web Video (`web_sources`: `bilibili` & `youtube`, with explicit per-episode
         `ep_map: {ep_key: {url, ranges, access_tier}}` and playable `segments`)
  2. Downstream SQLite Contract (`dist/anime_pool.db`): Exposes first-class `episodes` and
     `episode_sources` tables so any player (`moeroku` / `torlink`) queries `(item_id, ep_key)`
     directly with exact `bt + file_index + file_path` / `bili ep URL` / `yt watch URL`.
"""

__version__ = "0.4.0"
SCHEMA_VERSION = 4
SUPPORTED_SCHEMA_VERSIONS = frozenset({3, 4})

__all__ = ["__version__", "SCHEMA_VERSION", "SUPPORTED_SCHEMA_VERSIONS"]
