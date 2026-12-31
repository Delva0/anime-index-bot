"""Standalone, low-cost full-catalog anime multi-source pool bot (Schema v3 — Public Full Pool).

Architecture (2-Table Design):
  1. Public Full Pool (`全表`, this repo): Low-cost static maintenance of ample authentic sources per
     anime across all 18,470 Bangumi works, spanning multi-kind portable durable IDs:
       - BitTorrent / Magnet (`candidates`, monotonically unioned by `info_hash`)
       - Official & UGC Web Video (`web_sources`: `bilibili` & `youtube`, with exact playable segment
         ranges `[[url, [[start, end], ...]], ...]`, monotonically unioned by `(platform, source_key)`)
     No premature Top-3 truncation, no device/player selection bias, zero expiring CDN URLs, and
     zero private credentials; rejects ONLY universally bad/wrong entries.
  2. Personal Optimized Table (`优化表`, downstream local consumer): Reads from `dist/anime_pool.db`,
     lazily probes BT magnets via local route (`torlink`) or resolves direct Bilibili/YouTube HTTP
     streams on demand.
"""

__version__ = "0.3.0"
SCHEMA_VERSION = 3

__all__ = ["__version__", "SCHEMA_VERSION"]
