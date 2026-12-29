"""Standalone, low-cost full-catalog anime magnet pool bot (Schema v2 — Public Full Pool).

Architecture (2-Table Design):
  1. Public Full Pool (`全表`, this repo): Low-cost static maintenance of ample authentic magnet/BT
     candidates per anime across all 18,470 Bangumi works. No Top-3 truncation, no device/player
     selection bias; rejects ONLY universally bad/wrong entries and monotonically unions by info_hash.
  2. Personal Optimized Table (`优化表`, downstream local consumer): Copies/reads from the full pool,
     lazily runs high-concurrency online probing per watched anime, and shrinks it to 1 optimal source.
"""

__version__ = "0.2.0"
SCHEMA_VERSION = 2

__all__ = ["__version__", "SCHEMA_VERSION"]
