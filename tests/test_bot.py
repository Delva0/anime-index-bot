"""Comprehensive offline unit tests for anime-index-bot Schema v2 Public Full Pool (zero network calls)."""

from __future__ import annotations

import asyncio
import datetime as _dt
import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

import httpx

_SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

from anime_index_bot import SCHEMA_VERSION
from anime_index_bot.bencode import bencode_encode, verify_torrent_bytes
from anime_index_bot.catalog import (
    CatalogItem,
    build_sibling_tv_cutoff_map,
    export_catalog,
    is_unaired,
    load_catalog,
    partition_shard,
    sample_stratified,
)
from anime_index_bot.cli import main as cli_main
from anime_index_bot.report import generate_audit_report
from anime_index_bot.rules import (
    build_magnet,
    build_search_queries,
    build_strict_ref_titles,
    check_candidate_universal_gates,
    check_season_and_format,
    check_temporal_physics,
    check_universal_size_bounds,
    compute_title_relevance,
    distinguishing_tail_queries,
    extract_chapter_num,
    extract_romaji_from_hits,
    extract_season_num,
    is_live_action_jav,
    is_noise_release,
    merge_candidate_lists,
    parse_release_meta,
    select_full_pool_candidates,
    short_head_query,
    strip_core_stem,
    verify_source_files_against_item,
)
from anime_index_bot.store import (
    Overrides,
    apply_overrides_to_record,
    compile_sqlite,
    import_web_links_to_manifest,
    merge_shard_dirs,
    upsert_manifest_records,
)
from anime_index_bot.trackers import (
    extract_dmhy_torrent_url,
    parse_acgnx_rss,
    parse_dmhy_html,
    parse_mikan_rss,
    parse_nyaa_html,
)
from anime_index_bot.verifier import build_and_verify_item, verify_manifest


def _make_torrent(info_dict: dict, extra_top: dict | None = None) -> tuple[bytes, str]:
    """Build valid bencoded `.torrent` bytes and return `(raw_bytes, sha1_hex)`."""
    raw_info = bencode_encode(info_dict)
    ih = hashlib.sha1(raw_info).hexdigest().lower()
    top: dict = {b"announce": b"http://tracker.example/announce", b"info": info_dict}
    if extra_top:
        top.update(extra_top)
    return bencode_encode(top), ih


def _make_pool_record(
    *,
    item_id: str = "bgm:328609",
    title: str = "孤独摇滚！",
    orig: str = "ぼっち・ざ・ろっく！",
    platform: str = "TV",
    year: int = 2022,
    date: str = "2022-10-09",
    nsfw: bool = False,
    info_hash: str | None = None,
    release_title: str = "[LoliHouse] 孤独摇滚！ / Bocchi the Rock! [01-12 合集][WebRip 1080p][简繁内封]",
    published: str = "2022-12-25",
    size_bytes: int = 4_500_000_000,
    seeders: int = 35,
    relevance: float = 1.0,
) -> dict:
    ih = (info_hash or hashlib.sha1(f"{item_id}:{release_title}".encode()).hexdigest()).lower()
    return {
        "schema_version": SCHEMA_VERSION,
        "id": item_id,
        "title": title,
        "orig": orig,
        "platform": platform,
        "year": year,
        "date": date,
        "nsfw": nsfw,
        "status": "ok",
        "checked_at": "2026-12-28T10:00:00Z",
        "queries": build_search_queries(title=title, orig=orig),
        "candidates": [
            {
                "info_hash": ih,
                "magnet": build_magnet(ih, release_title),
                "title": release_title,
                "group": "LoliHouse",
                "trackers": ["DMHY", "Mikan"],
                "torrent_url": f"https://mikanime.tv/Download/{ih}.torrent",
                "page_url": f"https://mikanime.tv/Home/Episode/{ih}",
                "published": published,
                "size_bytes": size_bytes,
                "seeders": seeders,
                "leechers": 2,
                "downloads": 500,
                "trusted": True,
                "meta": {
                    "res": "1080p",
                    "container": "MKV",
                    "sub_lang": "简繁",
                    "has_zh": True,
                    "media": "WebRip",
                    "is_pack": True,
                },
                "relevance": relevance,
                "first_seen": "2026-12-28",
                "last_seen": "2026-12-28",
            }
        ],
        "audit_notes": [],
        "reject_summary": {},
    }


class TestBencodeMinimalVerification(unittest.TestCase):
    def test_single_multi_and_hybrid_sha1_and_extras(self) -> None:
        info = {
            b"name": b"TestShow",
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
            b"files": [
                {b"length": 350_000_000, b"path": [b"[Sub] TestShow - 02 [1080p].mkv"]},
                {b"length": 4096, b"path": [b".pad", b"4096"], b"attr": b"p"},
                {b"length": 360_000_000, b"path": [b"[Sub] TestShow - 01 [1080p].rmvb"]},
                {b"length": 55_000, b"path": [b"[Sub] TestShow - 01 [1080p].chs.ass"]},
                {b"length": 80_000_000, b"path": [b"SPs", b"[Sub] TestShow - NCOP [1080p].mkv"]},
            ],
        }
        raw, ih = _make_torrent(info)
        chk = verify_torrent_bytes(raw, expected_info_hash=ih)
        self.assertTrue(chk.passed)
        self.assertTrue(chk.bencode_ok)
        self.assertTrue(chk.hash_match)
        self.assertEqual(chk.computed_hash, ih)
        self.assertEqual(chk.video_count, 3)
        self.assertEqual(chk.main_video_count, 2)
        self.assertEqual([f["index"] for f in chk.files], [0, 2, 4])
        self.assertFalse(chk.files[0]["extra"])
        self.assertFalse(chk.files[1]["extra"])
        self.assertTrue(chk.files[2]["extra"])

        # Single-file torrent
        single_info = {
            b"name": b"Movie [1080p].mp4",
            b"length": 1_200_000_000,
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
        }
        raw_s, ih_s = _make_torrent(single_info)
        chk_s = verify_torrent_bytes(raw_s, expected_info_hash=ih_s)
        self.assertTrue(chk_s.passed)
        self.assertEqual(chk_s.files[0]["index"], 0)
        self.assertEqual(chk_s.main_video_count, 1)

        # Hybrid v1+v2 torrent
        hyb_info = {
            b"meta version": 2,
            b"name": b"HybridShow",
            b"piece length": 262144,
            b"pieces": b"\x11" * 20,
            b"files": [{b"length": 250_000_000, b"path": [b"HybridShow - 01.mkv"]}],
            b"file tree": {b"HybridShow - 01.mkv": {b"": {b"length": 250_000_000, b"pieces root": b"\x22" * 32}}},
        }
        raw_h, ih_h = _make_torrent(hyb_info)
        chk_h = verify_torrent_bytes(raw_h, expected_info_hash=ih_h)
        self.assertTrue(chk_h.passed)
        self.assertTrue(chk_h.is_hybrid)
        self.assertEqual(len(chk_h.info_hash_v2), 64)

    def test_tamper_corrupt_small_and_disc_dumps(self) -> None:
        raw, ih = _make_torrent({
            b"name": b"RealShow.mkv",
            b"length": 300_000_000,
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
        })
        chk_tamper = verify_torrent_bytes(raw.replace(b"RealShow.mkv", b"FakeShow.mkv"), expected_info_hash=ih)
        self.assertFalse(chk_tamper.passed)
        self.assertEqual(chk_tamper.reject_reason, "hash_mismatch")

        self.assertEqual(verify_torrent_bytes(b"<html>404</html>", expected_info_hash=ih).reject_reason, "invalid_bencode")

        raw_a, ih_a = _make_torrent({
            b"name": b"OST",
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
            b"files": [{b"length": 80_000_000, b"path": [b"01.flac"]}],
        })
        self.assertEqual(verify_torrent_bytes(raw_a, expected_info_hash=ih_a).reject_reason, "no_video_files")

        raw_t, ih_t = _make_torrent({
            b"name": b"stub.mp4",
            b"length": 5 * 1024 * 1024,
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
        })
        self.assertEqual(verify_torrent_bytes(raw_t, expected_info_hash=ih_t).reject_reason, "video_too_small")

        raw_b, ih_b = _make_torrent({
            b"name": b"Show_BD",
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
            b"files": [{b"length": 25_000_000_000, b"path": [b"BDMV", b"STREAM", b"00001.m2ts"]}],
        })
        chk_b = verify_torrent_bytes(raw_b, expected_info_hash=ih_b)
        self.assertFalse(chk_b.passed)
        self.assertTrue(chk_b.is_disc_dump)

        raw_m, ih_m = _make_torrent({
            b"name": b"HugeRaw",
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
            b"files": [{b"length": 65 * 1024**3, b"path": [b"00001.m2ts"]}],
        })
        self.assertTrue(verify_torrent_bytes(raw_m, expected_info_hash=ih_m).is_disc_dump)


class TestGeneralRulesAndFullPoolLogic(unittest.TestCase):
    def test_universal_size_bounds(self) -> None:
        self.assertTrue(check_universal_size_bounds(0, platform="TV")[0])
        self.assertFalse(check_universal_size_bounds(5 * 1024 * 1024, platform="TV")[0])
        self.assertTrue(check_universal_size_bounds(500 * 1024 * 1024, platform="TV")[0])
        self.assertFalse(check_universal_size_bounds(130 * 1024**3, platform="TV")[0])
        # Movie >45 GiB rejected unless 4K/2160p/UHD
        self.assertFalse(check_universal_size_bounds(60 * 1024**3, platform="剧场版", title="Movie [1080p]")[0])
        self.assertTrue(check_universal_size_bounds(60 * 1024**3, platform="剧场版", title="Movie [2160p 4K UHD]")[0])

    def test_monotonic_union_and_full_pool_selection(self) -> None:
        old_list = [
            {
                "info_hash": "1" * 40,
                "title": "[OldSub] Show [01-12][1080p]",
                "group": "OldSub",
                "trackers": ["DMHY"],
                "seeders": 0,
                "meta": {"is_pack": True},
                "relevance": 0.9,
                "first_seen": "2026-01-01",
                "last_seen": "2026-01-01",
            },
            {
                "info_hash": "2" * 40,
                "title": "[SubA] Show [01-12][1080p]",
                "group": "SubA",
                "trackers": ["Mikan"],
                "seeders": 0,
                "meta": {"is_pack": True},
                "relevance": 0.95,
                "first_seen": "2026-01-01",
                "last_seen": "2026-01-01",
            },
        ]
        new_list = [
            {
                "info_hash": "2" * 40,
                "title": "[SubA] Show [01-12][1080p]",
                "group": "SubA",
                "trackers": ["Nyaa"],
                "seeders": 42,
                "meta": {"is_pack": True, "res": "1080p"},
                "relevance": 0.95,
                "first_seen": "2026-12-28",
                "last_seen": "2026-12-28",
            },
            {
                "info_hash": "3" * 40,
                "title": "[SubB] Show - 01 [HEVC 10bit MKV]",
                "group": "SubB",
                "trackers": ["Nyaa"],
                "seeders": 0,  # S=0 MUST be preserved!
                "meta": {"is_pack": False, "container": "MKV"},
                "relevance": 0.9,
                "first_seen": "2026-12-28",
                "last_seen": "2026-12-28",
            },
        ]
        merged = merge_candidate_lists(old_list, new_list, today_iso="2026-12-28")
        by_h = {c["info_hash"]: c for c in merged}
        self.assertEqual(set(by_h.keys()), {"1" * 40, "2" * 40, "3" * 40})
        # Old hash preserved even when absent from new scrape
        self.assertEqual(by_h["1" * 40]["first_seen"], "2026-01-01")
        # Overlapping hash keeps earliest first_seen, refreshes last_seen, merges trackers & live seeders
        self.assertEqual(by_h["2" * 40]["first_seen"], "2026-01-01")
        self.assertEqual(by_h["2" * 40]["last_seen"], "2026-12-28")
        self.assertEqual(by_h["2" * 40]["trackers"], ["Mikan", "Nyaa"])
        self.assertEqual(by_h["2" * 40]["seeders"], 42)
        # S=0 MKV kept without bias
        self.assertEqual(by_h["3" * 40]["seeders"], 0)

        # Round-robin group diversity when capping singles above max_candidates
        many: list[dict] = [
            {"info_hash": f"a{i:039x}", "group": "PackGrp", "seeders": 10, "meta": {"is_pack": True}, "relevance": 1.0}
            for i in range(2)
        ]
        for i in range(10):
            many.append({"info_hash": f"b{i:039x}", "group": "SpamGroup", "seeders": 20, "meta": {"is_pack": False}, "relevance": 1.0})
        for i in range(3):
            many.append({"info_hash": f"c{i:039x}", "group": "AltGroup", "seeders": 5, "meta": {"is_pack": False}, "relevance": 1.0})
        selected = select_full_pool_candidates(many, max_candidates=6)
        self.assertEqual(len(selected), 6)
        self.assertEqual(sum(1 for c in selected if c["meta"]["is_pack"]), 2)
        # Both SpamGroup and AltGroup get represented (2 each) via round-robin!
        self.assertEqual(sum(1 for c in selected if c["group"] == "AltGroup"), 2)
        self.assertEqual(sum(1 for c in selected if c["group"] == "SpamGroup"), 2)

    def test_temporal_physics_and_strict_unaired(self) -> None:
        today = _dt.date(2026, 12, 28)
        self.assertTrue(is_unaired(CatalogItem("bgm:1", 1, "Future", date="2026-12-29", year=2026), today=today))
        self.assertFalse(is_unaired(CatalogItem("bgm:2", 2, "Today", date="2026-12-28", year=2026), today=today))
        self.assertTrue(is_unaired(CatalogItem("bgm:3", 3, "TBA", genres=("未定档",)), today=today))

        ok, reason = check_temporal_physics(
            anime_date="2026-07-05", anime_year=2026, cand_published="2019-04-12", cand_title="Old Show [1080p]"
        )
        self.assertFalse(ok)
        self.assertIn("published_before_premiere", reason)

        self.assertTrue(
            check_temporal_physics(
                anime_date="2026-07-05", anime_year=2026, cand_published="2026-06-15", cand_title="Show [1080p]"
            )[0]
        )
        self.assertFalse(
            check_temporal_physics(
                anime_date="2015-11-13", anime_year=2015, cand_published="2022-05-01", cand_title="Sing a Bit of Harmony (2021) [1080p]"
            )[0]
        )
        self.assertFalse(
            check_temporal_physics(
                anime_date="2022-10-01", anime_year=2022, cand_published="2023-01-01", cand_title="Show [2014] [BDRip]"
            )[0]
        )
        self.assertTrue(
            check_temporal_physics(
                anime_date="2022-04-01", anime_year=2022, cand_published="2024-08-01", cand_title="Show (2018-2024) Complete [1080p]"
            )[0]
        )

    def test_2char_cjk_and_2word_latin_guards(self) -> None:
        self.assertLess(compute_title_relevance("[ANi] [夏日重现 / Summer Time Rendering] - 01 [1080P]", ["夏日"]), 0.48)
        self.assertLess(compute_title_relevance("[LoliHouse] 夏日口袋 / Summer Pockets - 01 [WebRip]", ["夏日"]), 0.48)
        self.assertLess(compute_title_relevance("[夏日] 进击的巨人 - 01 [1080p]", ["夏日"]), 0.48)
        self.assertGreaterEqual(compute_title_relevance("[SubGroup] [夏日] - 01 [1080p]", ["夏日"]), 0.80)
        self.assertGreaterEqual(compute_title_relevance("[SubGroup] 夏日全集 [BDRip 1080p]", ["夏日"]), 0.80)

        self.assertEqual(compute_title_relevance("[Sub] FINAL FANTASY Brave Exvius, Side Story [1080p]", ["Brave Story"]), 0.0)
        self.assertGreaterEqual(compute_title_relevance("[Sub] Brave Story (2006) [BDRip 1080p]", ["Brave Story"]), 0.90)

    def test_query_normalization_noise_and_jav(self) -> None:
        q_ranma = build_search_queries(title="乱马1/2 邪恶之鬼", orig="らんま1/2 SUPER 邪悪の鬼")
        self.assertIn("乱马1/2", q_ranma["zh"])
        self.assertEqual(short_head_query(q_ranma["zh_core"]), "乱马1/2")
        self.assertEqual(strip_core_stem("銀河鉄道999〜消えた太陽系〜"), "銀河鉄道999")
        q_kon = build_search_queries(title="轻音少女", orig="けいおん!", aliases=("K-ON!", "K-ON!!"))
        self.assertIn("K-ON", q_kon["global"])

        self.assertTrue(is_noise_release("[Manga] Title 第01-02巻"))
        self.assertTrue(is_noise_release("Some Manga Title vol 06-10 [RAW]"))
        self.assertTrue(is_noise_release("Anime 主題歌 シングル [FLAC]"))
        self.assertTrue(is_noise_release("Show Complete [BDMV]"))
        self.assertFalse(is_noise_release("[SubGroup] Show Vol.1-6 [BDRip 1080p HEVC MKV]"))

        self.assertTrue(is_live_action_jav("SSNI531 Some Title [1080p]", is_nsfw=True))
        self.assertTrue(is_live_action_jav("[JAV] FC2-PPV-1234567 Uncensored", is_nsfw=True))
        self.assertFalse(is_live_action_jav("[Sub] Title OVA-001 [1080p]", is_nsfw=True))

    def test_redteam_round1_and_round2_zero_fp_regression_guards(self) -> None:
        # 1. CJK arc / mid-word / Latin extra-word guards
        self.assertLess(compute_title_relevance("[Up to 21°C] 影之诗F 方舟篇 / Shadowverse Flame: Arc-hen - 98", ["方舟"]), 0.48)
        self.assertLess(compute_title_relevance("[银色子弹][名侦探柯南][剧场版25映前总集篇 本厅刑警恋爱物语~结婚前夜~]", ["爱物语"]), 0.48)
        self.assertLess(compute_title_relevance("[RigAV1] Somali and the Forest Spirit S01 (COMPLETE)", ["Forest"]), 0.48)
        self.assertLess(compute_title_relevance("Isekai Office Worker The Other Worlds Books S01E01", ["OTHER WORLDS"]), 0.48)
        self.assertLess(compute_title_relevance("Detective Conan - 725 - Kaito Kid and the Blush Mermaid (Part II)", ["Kaito Kid"]), 0.48)

        # 2. Distinguishing title numbers (`1412`, `2`) vs calendar years (`1987`)
        self.assertLess(compute_title_relevance("[Judas] Magic Kaito 1412 (Complete Series) [BD 1080p]", ["魔术快斗", "Magic Kaito"]), 0.48)
        self.assertLess(compute_title_relevance("[DBD-Raws][魔术快斗1412/Magic Kaito1412][01-24TV全集]", ["魔术快斗", "Magic Kaito"]), 0.48)
        self.assertLess(compute_title_relevance("【RH字幕组】森田同学很沉默2[Morita-san_wa_Mukuchi2][13]", ["森田同学很沉默"]), 0.48)
        self.assertGreaterEqual(compute_title_relevance("[Shiniori-Raws] Esper Mami 1987 Remastered", ["Esper Mami"]), 0.90)
        self.assertGreaterEqual(compute_title_relevance("[Judas] Magic Kaito 1412 (Complete Series)", ["魔术快斗1412", "Magic Kaito 1412"]), 0.90)

        # 3. Colon anthology subtitles never stripped; light-novel `～` English colon tagline allowed
        anth_refs = build_strict_ref_titles(
            title="世界名作剧场·完结版 寻母三千里",
            orig="世界名作劇場・完結版 母をたずねて三千里",
            aliases=("Sekai Meisaku Gekijou Kanketsu Ban: Haha o Tazunete Sanzenri",),
            platform="TV",
        )
        self.assertNotIn("Sekai Meisaku Gekijou Kanketsu Ban", anth_refs)
        self.assertLess(compute_title_relevance("[DarkWispers] Sekai Meisaku Gekijou Kanketsu Ban: Perrine Monogatari", anth_refs), 0.48)

        q_ln = build_search_queries(
            title="地狱模式～喜欢挑战特殊成就的玩家在废设定的异世界成为无双～",
            orig="ヘルモード ～やり込み好きのゲーマーは廃設定の異世界で無双する～",
            aliases=("HELL MODE: The Hardcore Gamer Dominates in Another World with Garbage Balancing",),
        )
        self.assertIn("hell mode", q_ln["global"].lower())
        self.assertEqual(strip_core_stem("White Road"), "White Road")
        q_mix = build_search_queries(title="目色", orig="めじょく", aliases=("めじょく Sextra Credit",))
        self.assertEqual(q_mix["global"], "Sextra Credit")

        # 4. Stop-word head guard
        for bad_title in ("Notes on Monstropedia", "The Forest Is Alive", "加油吧 中村君", "世界名作童话 十二个月"):
            self.assertEqual(short_head_query(bad_title), "")

        # 5. Symmetric season / chapter / format guards
        self.assertEqual(extract_season_num("おにくだいすき！ ゼウシくん（2期）第1話"), 2)
        self.assertEqual(extract_season_num("【RH字幕组】森田同学很沉默2[Morita-san_wa_Mukuchi2][13]"), 2)
        self.assertEqual(extract_season_num("[H-Enc] Showtime! Uta no Onee-san Datte Shitai 2 - 01 [1080p]"), 2)
        self.assertEqual(extract_chapter_num("宇宙战舰大和号2202 第二章「发进篇」"), 2)

        self.assertFalse(check_season_and_format(cand_title="[桜都字幕组] Show Time！唱歌的大姐姐也想做 [01-08 Fin]", platform="TV", item_title="Show Time！唱歌的大姐姐也想做 第二季")[0])
        self.assertTrue(check_season_and_format(cand_title="[H-Enc] Showtime! Uta no Onee-san Datte Shitai 2 - 01", platform="TV", item_title="Show Time！唱歌的大姐姐也想做 第二季")[0])
        self.assertFalse(check_season_and_format(cand_title="[CCS-Raws] 森田さんは無口。 第01話 (TVS MPEG2-TS 1440x1080).ts", platform="OVA", item_title="森田同学很沉默 OVA")[1])
        self.assertFalse(check_season_and_format(cand_title="(group) Dr. Slump & Arale-chan TV Specials", platform="剧场版", item_title="阿拉蕾 哦呦呦！那那巴城的秘宝")[1])
        self.assertFalse(check_season_and_format(cand_title="[拨雪] 鏈鋸人 蕾潔篇 / Chainsaw Man - Reze Arc [WebRip]", platform="TV", item_title="链锯人", item_orig="チェンソーマン")[1])
        self.assertFalse(check_season_and_format(cand_title="[Rododendron] Esper Mami: Hoshizora no Dancing Doll (WEB 720p)", platform="TV", item_title="超能力魔美", item_orig="エスパー魔美")[1])
        self.assertFalse(check_season_and_format(cand_title="【MAFS】[宇宙战舰大和号2202][24-26 第七章]", platform="剧场版", item_title="宇宙战舰大和号2202 第二章")[0])

        # 6. Auto-Romaji skips tech brackets & studio credits
        self.assertEqual(extract_romaji_from_hits([{"title": "幼なじみと同級生 (HOT BEAR) (ep. 1-2)", "relevance": 1.0}]), "")
        self.assertEqual(extract_romaji_from_hits([{"title": "[Group] 某OVA (DVD 640x480 WMV9)", "relevance": 1.0}]), "")
        self.assertEqual(
            extract_romaji_from_hits([{"title": "[Sub] 某动画 [1440x1080 MPEG2] (Ishida to Asakura) - 01", "relevance": 1.0}]),
            "ishida to asakura",
        )

        # 7. Generic bigram `学园` cannot match unrelated show; `International` edition preserved
        self.assertLess(compute_title_relevance("学園アイドルマスター Story of Re;IRIS [WEB 1080p]", ["“Story of Re;IRIS”初星学园的日常"]), 0.48)
        self.assertLess(compute_title_relevance("[wham] Mezzo Forte OVA (DVD 768x576)", ["次强音 国际版", "MEZZO FORTE International Version"]), 0.48)

        # 8. PC games, Hi-Res FLAC audio-only, `feat.` stubs, and `6,44GB` size vs `[GB]` subtitle
        self.assertTrue(is_noise_release("[NetShowBT][Distant.Worlds.Universe.v1.9.5.10.CHS.Green.Edition-ALI213][免安装简体中文绿色版]"))
        self.assertTrue(is_noise_release("[JMAX] OPテーマ「風のアンセム」／Eve feat.suis from ヨルシカ [FLAC 96kHz/24bit]"))
        self.assertFalse(is_noise_release("[wham] Mezzo Forte OVA (DVD 768x576 Hi10 FLAC AC3)"))
        q_mv = build_search_queries(title="風のアンセム feat. suis from ヨルシカ", orig="風のアンセム feat. suis from ヨルシカ")
        self.assertNotEqual(q_mv["global"].lower(), "feat. suis from")

        m_ita = parse_release_meta("[ItachiUchiha] Chainsaw Man - S01 [BDRip 1080p][Subs ITA-ENG][6,44GB]")
        self.assertFalse(m_ita["has_zh"])
        m_gb = parse_release_meta("[Sub] Chainsaw Man [01-12][1080P][GB][MP4]")
        self.assertTrue(m_gb["has_zh"])

        # 9. Boxset file-proof & mega-TV dump guards
        f_ok_box_yes, _, fp_yes = verify_source_files_against_item(
            title="高达创战者 GM的逆袭",
            orig="ガンダムビルドファイターズ GMの逆襲",
            aliases=("Gundam Build Fighters: GM's Counterattack",),
            platform="WEB",
            year=2017,
            source_title="Gundam Build Fighters Special Build Disc OVA+SP",
            files=[{"path": "[Gundam Build Fighters GM no Gyakushuu][1080P].mkv", "size": 2_400_000_000, "extra": False}],
            needs_file_proof=True,
        )
        self.assertTrue(f_ok_box_yes and fp_yes)
        f_ok_mega, f_err_mega, _ = verify_source_files_against_item(
            title="火影忍者疾风传 剧场版",
            orig="劇場版 NARUTO",
            platform="剧场版",
            year=2010,
            source_title="Naruto Complete",
            files=[{"path": f"TV/Ep{i:03d}.mkv", "size": 200_000_000, "extra": False} for i in range(1, 45)],
        )
        self.assertFalse(f_ok_mega)
        self.assertIn("movie_mega_tv_dump", f_err_mega)

    def test_round3_full_pool_redteam_zero_fp_guards(self) -> None:
        # 1. CJK-adjacent BDISO/原盘, subtitle-only packs, and single-vol raw manga rejected
        self.assertTrue(is_noise_release("Card Captor Sakura Movie 2 2000 Blu-ray 台版原盘ISO 国日双语"))
        self.assertTrue(is_noise_release("[Abysswalker] Hentai Subtitles Collection 2023-06-27"))
        self.assertTrue(is_noise_release("恋するシロクマ 第03巻 [Koisuru Shirokuma vol 03]", size_bytes=39_400_000))
        # Legitimate NSFW OVA `第1巻` with `THE ANIMATION` NOT falsely flagged as manga
        self.assertFalse(is_noise_release("[Studio] Fleur THE ANIMATION 第1巻 [DVD]", size_bytes=500_000_000))

        # 2. `auto_romaji` never extracts `[Hentai]` or `[Legenda em Hardsub]` or non-CJK tags
        self.assertEqual(extract_romaji_from_hits([{"title": "Ogenki Clinic (Hentai) [DVDRip]", "relevance": 1.0}]), "")
        self.assertEqual(extract_romaji_from_hits([{"title": "めじょく Mejoku [Legenda em Hardsub]", "relevance": 1.0}]), "")

        # 3. `WEB` format gate & catalog-sibling TV disambiguation (e.g. 2012 WEB vs 2013 TV)
        self.assertFalse(check_season_and_format(cand_title="[MiraiAnime] Kyousougiga (TV) [Season 1 + Specials] [WEB 1080p]", platform="WEB", item_title="京骚戏画")[1])
        self.assertFalse(check_season_and_format(cand_title="[Leopard-Raws] 京騷戲畫 (2013) - 10 RAW (MX 1280x720).mp4", platform="WEB", item_title="京骚戏画")[1])
        self.assertTrue(check_season_and_format(cand_title="[Judas] Kyousougiga (2011-2013) (Season 1 + ONAs) [BD 1080p]", platform="WEB", item_title="京骚戏画")[1])
        self.assertTrue(check_season_and_format(cand_title="[ANK-Raws] 京騒戯画 Kyousougiga Vol.0 (BDRip)", platform="WEB", item_title="京骚戏画")[1])

        sib_map = build_sibling_tv_cutoff_map([
            CatalogItem("bgm:42342", 42342, "京骚戏画", "京騒戯画", platform="WEB", year=2012, date="2012-08-31"),
            CatalogItem("bgm:79114", 79114, "京骚戏画", "京騒戯画", platform="TV", year=2013, date="2013-10-02"),
        ])
        self.assertEqual(sib_map.get("bgm:42342"), "2013-10-02")
        self.assertFalse(check_temporal_physics(anime_date="2012-08-31", anime_year=2012, cand_published="2013-10-09", cand_title="[Commie] Kyousougiga - 01.mkv", platform="WEB", sibling_tv_after="2013-10-02")[0])
        self.assertFalse(check_temporal_physics(anime_date="2012-08-31", anime_year=2012, cand_published="2023-07-20", cand_title="[Beatrice-Raws] Kyousougiga [BDRip 1080p]", platform="WEB", sibling_tv_after="2013-10-02")[0])
        self.assertTrue(check_temporal_physics(anime_date="2012-08-31", anime_year=2012, cand_published="2020-03-24", cand_title="[Judas] Kyousougiga (2011-2013) (Season 1 + ONAs)", platform="WEB", sibling_tv_after="2013-10-02")[0])

        # 4. Head-overlapping tail token (`card` in `Cardcaptor`) cannot match `Clear Card` / Movie 1
        ccs_refs = ["魔卡少女樱 被封印的卡片", "Cardcaptor Sakura: The Sealed Card"]
        self.assertLess(compute_title_relevance("[Cleo] Cardcaptor Sakura Clear Card-Hen [BD1080p]", ccs_refs, platform="剧场版"), 0.48)
        self.assertLess(compute_title_relevance("[naiyas] Cardcaptor Sakura Movie - I 1999 (BD 1080p).mkv", ccs_refs, platform="剧场版"), 0.48)
        self.assertGreaterEqual(compute_title_relevance("[NOGRP] Cardcaptor Sakura the Movie 2: The Sealed Card (2000)", ccs_refs, platform="剧场版"), 0.70)
        self.assertFalse(check_temporal_physics(anime_date="2000-07-15", anime_year=2000, cand_published="2022-03-01", cand_title="[naiyas] Cardcaptor Sakura Movie - I 1999 (BD 1080p)", platform="剧场版")[0])
        self.assertFalse(check_season_and_format(cand_title="[Judas] Card Captor Sakura (Seasons 1-2 + Movies 1-2)", platform="剧场版", item_title="魔卡少女樱 被封印的卡片")[1])

        # 5. Descending/spaced `1412 - 15`, glued `1412合集`, and multi-franchise Conan mega-bundle rejected
        self.assertLess(compute_title_relevance("[DeadFish] Magic Kaito 1412 - 15 [720p].mp4", ["魔术快斗", "Magic Kaito"]), 0.48)
        self.assertLess(compute_title_relevance("[APTX4869][MAGIC KAITO1412][魔术快斗1412合集][BDRIP]", ["魔术快斗", "Magic Kaito"]), 0.48)
        self.assertLess(compute_title_relevance("[Mystery-Fansub][Detective Conan 491-504 & 705-856 & SPs][Movies 9,18-20][Magic Kaito 1-15]", ["魔术快斗", "Magic Kaito"]), 0.48)

        # 6. Compilation recap, dash-subtitle movie on TV, and chibi web spin-off on OVA rejected (while real OVA subtitle passes!)
        self.assertFalse(check_season_and_format(cand_title="[SubsPlease] Chainsaw Man - The Compilation - 01 (1080p).mkv", platform="TV", item_title="链锯人")[1])
        self.assertFalse(check_season_and_format(cand_title="[DOMO_LUURAH] Esper Mami - Hoshizora no Dancing Doll.mkv", platform="TV", item_title="超能力魔美", item_orig="エスパー魔美")[1])
        self.assertFalse(check_season_and_format(cand_title="[Matcha] Under the Dog - Anthea-chan [Web][1080p].mkv", platform="OVA", item_title="Under The Dog", item_orig="Under The Dog")[1])
        self.assertTrue(check_season_and_format(cand_title="[黒ネズミたち] ALDNOAH.ZERO 雨之断章 -The Penultimate Truth-", platform="OVA", item_title="ALDNOAH.ZERO 雨之断章 -The Penultimate Truth-")[1])

        # 7. Mixed-script title query not truncated to bare brand prefix (`NARUTO` / `Picture Drama`)
        q_nar = build_search_queries(title="火影忍者疾风传 剧场版 鸣人、魔神与三个愿望", orig="劇場版 NARUTO -ナルト- そよかぜ伝")
        self.assertNotEqual(q_nar["global"], "NARUTO")
        q_pd = build_search_queries(title="组长女儿和照料专员 Picture Drama", orig="組長娘と世話係 ピクチャードラマ")
        self.assertNotEqual(q_pd["global"], "Picture Drama")

        # 8. `parse_release_meta` fixes: leading numeric group ignored, `Ep1 [18]` -> EP01, `[CHI]` -> has_zh, `[01-08Fin]` -> is_pack
        self.assertEqual(parse_release_meta("[129.3字幕组][超能力魔美][001][DVDRip]")["ep_label"], "EP001")
        self.assertEqual(parse_release_meta("[Hentai] Sextra Credit Ep1 [18]")["ep_label"], "EP01")
        self.assertTrue(parse_release_meta("[Erai-raws] Blue Archive - 01 [1080p][ENG][CHI]")["has_zh"])
        self.assertTrue(parse_release_meta("[Sub] Show [01-08Fin][1080p]")["is_pack"])

        # 9. Promo CM/PV clips NEVER satisfy boxset proof; glued single-word alias (`忘却Battery`) never leaks bare `Battery`
        ok_cm, _, fp_cm = verify_source_files_against_item(
            title="高达创战者 GM的逆袭",
            orig="ガンダムビルドファイターズ GMの逆襲",
            aliases=("Gundam Build Fighters: GM's Counterattack",),
            platform="WEB",
            year=2017,
            source_title="Gundam Build Fighters Special Build Disc OVA+SP",
            files=[{"path": "extra/[Gundam Build Fighters GM no Gyakushuu CM #01].mkv", "size": 30_000_000, "extra": True}],
            needs_file_proof=True,
        )
        self.assertFalse(ok_cm)
        self.assertFalse(fp_cm)

        refs_bat = build_strict_ref_titles(title="失忆投捕", orig="忘却バッテリー", aliases=("忘却Battery", "Oblivion Battery"), platform="TV")
        self.assertNotIn("Battery", refs_bat)
        refs_sex = build_strict_ref_titles(title="目色", orig="めじょく", aliases=("めじょく Sextra Credit",), platform="OVA")
        self.assertIn("Sextra Credit", refs_sex)

        # 10. Stage-2 distinguishing subtitle-tail helper extracts high-specificity tails only
        zt, gt = distinguishing_tail_queries(
            title="世界名作童话 十二个月",
            orig="世界名作童話 森は生きている",
            aliases=("The Forest Is Alive",),
        )
        self.assertEqual(zt, "十二个月")
        self.assertEqual(gt, "森は生きている")
        # Short / non-specific tails are ignored
        zt2, gt2 = distinguishing_tail_queries(title="某番 TV", orig="SomeShow OVA")
        self.assertEqual((zt2, gt2), ("", ""))


class TestTrackerParsers(unittest.TestCase):
    def test_dmhy_nyaa_mikan_acgnx_parsers(self) -> None:
        ih = "0123456789abcdef0123456789abcdef01234567"
        dmhy_html = f"""
        <table id="topic_list"><tbody><tr>
          <td>2025/04/10 12:00</td><td>動畫</td>
          <td><a href="/topics/list/team_id/12">LoliHouse</a>
              <a href="/topics/view/999_test.html">[LoliHouse] Show - 01 [1080p]</a></td>
          <td><a href="magnet:?xt=urn:btih:{ih}">mag</a></td>
          <td>412.5MB</td><td>32</td><td>4</td><td>510</td>
        </tr></tbody></table>
        """
        dmhy_rows = parse_dmhy_html(dmhy_html)
        self.assertEqual(len(dmhy_rows), 1)
        self.assertEqual(dmhy_rows[0]["info_hash"], ih)
        self.assertEqual(
            extract_dmhy_torrent_url('<a href="//dl.dmhy.org/2025/04/10/abc.torrent">dl</a>'),
            "https://dl.dmhy.org/2025/04/10/abc.torrent",
        )

        nyaa_html = f"""
        <table><tbody><tr class="success">
          <td><a title="Anime - English-translated" href="/?c=1_2">cat</a></td>
          <td><a href="/view/12345" title="[SubsPlease] Show - 01 (1080p)">Show</a></td>
          <td><a href="/download/12345.torrent">dl</a><a href="magnet:?xt=urn:btih:{ih}">m</a></td>
          <td>1.2 GiB</td><td>2025-04-11 08:00</td><td>240</td><td>12</td><td>5000</td>
        </tr></tbody></table>
        """
        self.assertEqual(parse_nyaa_html(nyaa_html, "Nyaa", "https://nyaa.si")[0]["seeders"], 240)

        mikan_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0" xmlns:m="https://mikanani.me/0.1/"><channel><item>
          <title>[ANi] Show - 01 [1080P][MP4]</title>
          <link>https://mikanime.tv/Home/Episode/{ih}</link>
          <enclosure url="https://mikanime.tv/Download/{ih}.torrent" length="380000000" />
          <m:torrent><m:pubDate>2025-04-10T15:00:00</m:pubDate></m:torrent>
        </item></channel></rss>"""
        self.assertEqual(parse_mikan_rss(mikan_xml)[0]["size_bytes"], 380000000)

        acgnx_xml = f"""<?xml version="1.0" encoding="UTF-8"?>
        <rss version="2.0"><channel><item>
          <title>[Sub] Show - 01 [1080p]</title>
          <category>動畫</category>
          <link>https://share.acgnx.se/show-{ih}.html</link>
          <pubDate>Thu, 10 Apr 2025 12:00:00 +0000</pubDate>
          <description>Size: 400 MB</description>
          <enclosure url="magnet:?xt=urn:btih:{ih}" />
        </item></channel></rss>"""
        acgnx_rows = parse_acgnx_rss(acgnx_xml)
        self.assertEqual(acgnx_rows[0]["category"], "動畫")
        self.assertEqual(acgnx_rows[0]["published"], "2025-04-10")


class TestStoreVerifierCompileAndE2E(unittest.TestCase):
    def test_overrides_monotonic_merge_sqlite_and_report(self) -> None:
        rec = _make_pool_record()
        orig_ih = rec["candidates"][0]["info_hash"]
        pin_ih = "f" * 40
        ov = Overrides(
            pins={rec["id"]: [{"info_hash": pin_ih, "title": "Pinned Release"}]},
            blacklist_hashes={orig_ih},
            blacklist_by_item={},
        )
        updated = apply_overrides_to_record(rec, ov)
        self.assertEqual(updated["status"], "ok")
        self.assertEqual(len(updated["candidates"]), 1)
        self.assertEqual(updated["candidates"][0]["info_hash"], pin_ih)
        self.assertTrue(updated["candidates"][0]["pinned"])

        ov_ban = Overrides(blacklist_by_item={rec["id"]: {orig_ih}})
        banned_rec = apply_overrides_to_record(rec, ov_ban)
        self.assertEqual(banned_rec["status"], "missing")
        self.assertEqual(banned_rec["candidates"], [])

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mdir = root / "manifest"
            shards = mdir / "shards"
            shards.mkdir(parents=True)
            (mdir / "overrides.json").write_text('{"pins":{},"blacklist_hashes":[],"blacklist_by_item":{}}', encoding="utf-8")

            r1 = _make_pool_record(item_id="bgm:328609", year=2022, date="2022-10-09", info_hash="1" * 40)
            r1_extra = _make_pool_record(
                item_id="bgm:328609",
                year=2022,
                date="2022-10-09",
                info_hash="2" * 40,
                release_title="[SubB] 孤独摇滚！ / Bocchi the Rock! [01-12][1080p]",
            )
            r2 = {
                "schema_version": SCHEMA_VERSION,
                "id": "bgm:999999",
                "title": "未来新番",
                "orig": "Future Anime",
                "platform": "TV",
                "year": 2029,
                "date": "2029-04-01",
                "nsfw": False,
                "status": "unaired",
                "checked_at": "2026-12-28T10:00:00Z",
                "queries": {},
                "candidates": [],
                "audit_notes": ["unaired_skipped"],
                "reject_summary": {},
            }
            upsert_manifest_records(shards, {r1["id"]: r1, r2["id"]: r2})

            # Monotonic matrix merge preserves BOTH info_hashes on bgm:328609!
            other_shards = root / "other_shards"
            upsert_manifest_records(other_shards, {r1_extra["id"]: r1_extra})
            total = merge_shard_dirs([other_shards], shards)
            self.assertEqual(total, 2)

            rep = verify_manifest(mdir, today=_dt.date(2026, 12, 28))
            self.assertTrue(rep.ok, f"Unexpected errors: {rep.errors}")
            self.assertEqual(rep.stats["ok"], 1)
            self.assertEqual(rep.stats["total_candidates"], 2)
            self.assertEqual(rep.stats["unaired"], 1)

            # Compile compact SQLite `anime_pool.db`
            db_out = root / "dist" / "anime_pool.db"
            cstats = compile_sqlite(mdir, db_out)
            self.assertEqual(cstats["ok_items"], 1)
            self.assertEqual(cstats["total_candidates"], 2)

            conn = sqlite3.connect(str(db_out))
            try:
                rows = conn.execute("SELECT id, status, candidate_count FROM items ORDER BY bgm_id").fetchall()
                self.assertEqual(rows, [("bgm:328609", "ok", 2), ("bgm:999999", "unaired", 0)])
                c_cnt = conn.execute("SELECT COUNT(*) FROM candidates").fetchone()[0]
                self.assertEqual(c_cnt, 2)
            finally:
                conn.close()

            rep_md = generate_audit_report(mdir, root / "reports" / "audit_report.md", today=_dt.date(2026, 12, 28))
            txt = rep_md.read_text(encoding="utf-8")
            self.assertIn("PASS", txt)
            self.assertIn("bgm:328609", txt)

            # CLI exit codes
            self.assertEqual(cli_main(["verify", "--strict", "--manifest-dir", str(mdir)]), 0)
            self.assertEqual(cli_main(["compile", "--manifest-dir", str(mdir), "--out", str(db_out)]), 0)

    def test_offline_verifier_catches_all_v2_violations(self) -> None:
        today = _dt.date(2026, 12, 28)

        with tempfile.TemporaryDirectory() as td:
            mdir = Path(td) / "manifest"
            shards = mdir / "shards"
            shards.mkdir(parents=True)
            bad_ih = "e" * 40
            (mdir / "overrides.json").write_text(
                json.dumps({"pins": {}, "blacklist_hashes": [bad_ih], "blacklist_by_item": {}}),
                encoding="utf-8",
            )
            bad_rec = _make_pool_record(
                item_id="bgm:500001",
                year=2027,
                date="2027-07-01",
                info_hash=bad_ih,
                published="2020-01-01",
                size_bytes=2 * 1024 * 1024,  # <10 MiB stub!
            )
            (shards / "2027.jsonl").write_text(json.dumps(bad_rec, ensure_ascii=False) + "\n", encoding="utf-8")
            rep = verify_manifest(mdir, today=today)
            self.assertFalse(rep.ok)
            codes = {e.code for e in rep.errors}
            self.assertIn("unaired_leak", codes)
            self.assertIn("blacklisted_hash_present", codes)
            self.assertIn("temporal_violation", codes)
            self.assertIn("size_violation", codes)

        # JAV / Noise / Season / Format / Unrelated hash collision
        with tempfile.TemporaryDirectory() as td:
            mdir = Path(td) / "manifest"
            shards = mdir / "shards"
            shards.mkdir(parents=True)
            (mdir / "overrides.json").write_text('{"pins":{},"blacklist_hashes":[],"blacklist_by_item":{}}', encoding="utf-8")
            shared_ih = "d" * 40
            recs = [
                _make_pool_record(item_id="bgm:601", title="Hentai OVA", orig="Hentai OVA", platform="OVA", year=2023, date="2023-03-01", nsfw=True, release_title="SSNI531 Hentai OVA [1080p]", published="2023-04-01"),
                _make_pool_record(item_id="bgm:602", title="漫改测试", orig="Manga Test", platform="TV", year=2023, date="2023-03-01", release_title="漫改测试 vol 06-10 [RAW]", published="2023-04-01"),
                _make_pool_record(item_id="bgm:603", title="某奇幻物语", orig="Fantasy Tale", platform="TV", year=2023, date="2023-03-01", release_title="[Sub] 某奇幻物语 Season 2 [1080p]", published="2023-04-01"),
                _make_pool_record(item_id="bgm:604", title="某科幻番", orig="SciFi Show", platform="TV", year=2023, date="2023-03-01", release_title="[Sub] 某科幻番 剧场版 [1080p]", published="2023-04-01"),
                _make_pool_record(item_id="bgm:701", title="阿尔法物语", orig="Alpha Tale", year=2022, date="2022-01-10", info_hash=shared_ih, release_title="[Sub] 阿尔法物语 - 01 [1080p]"),
                _make_pool_record(item_id="bgm:702", title="贝塔战记", orig="Beta Chronicle", year=2022, date="2022-02-10", info_hash=shared_ih, release_title="[Sub] 贝塔战记 - 01 [1080p]"),
            ]
            upsert_manifest_records(shards, {r["id"]: r for r in recs})
            rep2 = verify_manifest(mdir, today=today)
            codes2 = {e.code for e in rep2.errors}
            self.assertIn("jav_leak", codes2)
            self.assertIn("noise_leak", codes2)
            self.assertIn("season_violation", codes2)
            self.assertIn("format_violation", codes2)
            self.assertIn("cross_item_hash_collision", codes2)

    def test_stratified_sampling_shard_partition_and_catalog_export(self) -> None:
        items = [
            CatalogItem(f"bgm:{i}", i, f"Title_{yr}_{plat}", f"Orig_{yr}_{plat}", platform=plat, year=yr, date=f"{yr}-04-01", nsfw=nsfw)
            for i, (yr, plat, nsfw) in enumerate(
                [(y, p, n) for y in (1995, 2008, 2018, 2024, 2026) for p, n in (("TV", False), ("剧场版", False), ("OVA", True))],
                1,
            )
        ]
        s1 = sample_stratified(items, 10, seed=42, today=_dt.date(2026, 12, 28))
        s2 = sample_stratified(items, 10, seed=42, today=_dt.date(2026, 12, 28))
        self.assertEqual([x.id for x in s1], [x.id for x in s2])

        all_parts = [x for k in range(1, 5) for x in partition_shard(items, f"{k}/4")]
        self.assertEqual(sorted(x.id for x in all_parts), sorted(x.id for x in items))

        with tempfile.TemporaryDirectory() as td:
            db_p = Path(td) / "anime.db"
            conn = sqlite3.connect(str(db_p))
            conn.execute("CREATE TABLE items (ord INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL, meta TEXT NOT NULL)")
            conn.execute("CREATE TABLE item_tags (id TEXT NOT NULL, tag TEXT NOT NULL, PRIMARY KEY (id, tag))")
            for it in items[:4]:
                conn.execute("INSERT INTO items(id, meta) VALUES (?, ?)", (it.id, json.dumps({"title": it.title, "orig": it.orig, "platform": it.platform, "year": it.year, "date": it.date, "nsfw": it.nsfw})))
            conn.commit()
            conn.close()
            gz1, gz2 = Path(td) / "c1.jsonl.gz", Path(td) / "c2.jsonl.gz"
            self.assertEqual(export_catalog(db_p, gz1), 4)
            self.assertEqual(export_catalog(db_p, gz2), 4)
            self.assertEqual(gz1.read_bytes(), gz2.read_bytes())
            self.assertEqual(len(load_catalog(gz1)), 4)

    def test_v2_low_cost_e2e_zero_torrent_and_surgical_boxset_probe(self) -> None:
        ih_zh = "a" * 40
        ih_en = "b" * 40
        ih_dead = "c" * 40
        ih_old = "d" * 40

        raw_box, ih_box = _make_torrent({
            b"name": b"Gundam_Boxset",
            b"piece length": 262144,
            b"pieces": b"\x00" * 20,
            b"files": [
                {b"length": 2_200_000_000, b"path": [b"[Gundam Build Fighters GM no Gyakushuu][1080p].mkv"]},
            ],
        })

        requests_seen: list[str] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            u = str(request.url)
            requests_seen.append(u)
            if "mikanime.tv/RSS/Search" in u or "mikanani.me/RSS/Search" in u:
                if "星光少女" in request.url.params.get("searchstr", ""):
                    xml = f"""<?xml version="1.0" encoding="UTF-8"?>
                    <rss version="2.0" xmlns:m="https://mikanani.me/0.1/"><channel>
                      <item>
                        <title>[LoliHouse] 星光少女 / Starlight [01-12 合集][1080p][简繁内封]</title>
                        <link>https://mikanime.tv/Home/Episode/{ih_zh}</link>
                        <enclosure url="https://mikanime.tv/Download/{ih_zh}.torrent" length="4200000000" />
                        <m:torrent><m:pubDate>2025-04-12T10:00:00</m:pubDate></m:torrent>
                      </item>
                    </channel></rss>"""
                    return httpx.Response(200, text=xml)
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            if "nyaa.si" in u and "/download/" not in u:
                q_p = request.url.params.get("q", "")
                if "Starlight" in q_p:
                    html = f"""<table><tbody>
                      <tr class="success">
                        <td><a title="Anime - English-translated" href="/?c=1_2">c</a></td>
                        <td><a href="/view/777" title="[SubsPlease] Starlight - 01 (1080p)">t</a></td>
                        <td><a href="/download/777.torrent">d</a><a href="magnet:?xt=urn:btih:{ih_en}">m</a></td>
                        <td>600 MiB</td><td>2025-04-12 12:00</td><td>350</td><td>10</td><td>4000</td>
                      </tr>
                      <tr>
                        <td><a title="Anime - Raw" href="/?c=1_4">c</a></td>
                        <td><a href="/view/778" title="[DeadGroup] Starlight [01-12][BDRip 1080p HEVC 10bit MKV]">t</a></td>
                        <td><a href="/download/778.torrent">d</a><a href="magnet:?xt=urn:btih:{ih_dead}">m</a></td>
                        <td>8.2 GiB</td><td>2025-04-15 12:00</td><td>0</td><td>0</td><td>50</td>
                      </tr>
                    </tbody></table>"""
                    return httpx.Response(200, text=html)
                if "Gundam Build Fighters" in q_p:
                    html = f"""<table><tbody><tr>
                      <td><a title="Anime - English-translated" href="/?c=1_2">c</a></td>
                      <td><a href="/view/900" title="[Group] Gundam Build Fighters Special Build Disc OVA+SP [BDRip 1080p]">t</a></td>
                      <td><a href="/download/900.torrent">d</a><a href="magnet:?xt=urn:btih:{ih_box}">m</a></td>
                      <td>4.0 GiB</td><td>2017-12-01 12:00</td><td>12</td><td>1</td><td>200</td>
                    </tr></tbody></table>"""
                    return httpx.Response(200, text=html)
                return httpx.Response(200, text="<table><tbody></tbody></table>")
            if "nyaa.si/download/900.torrent" in u:
                return httpx.Response(200, content=raw_box)
            if "share.dmhy.org" in u:
                return httpx.Response(200, text='<table id="topic_list"><tbody></tbody></table>')
            if "share.acgnx.se" in u:
                return httpx.Response(200, text="<rss><channel></channel></rss>")
            return httpx.Response(404)

        async def _run() -> None:
            transport = httpx.MockTransport(_handler)
            async with httpx.AsyncClient(transport=transport) as cli:
                # 1. Unaired -> 0 HTTP requests
                before = len(requests_seen)
                u_item = CatalogItem("bgm:9001", 9001, "未播新番", "Future", platform="TV", year=2028, date="2028-01-01")
                rec_u = await build_and_verify_item(clients=[cli], item=u_item, today=_dt.date(2026, 12, 28))
                self.assertEqual(rec_u["status"], "unaired")
                self.assertEqual(len(requests_seen), before)

                # 2. Direct-match aired item -> collects ALL 3 (incl. S=0 HEVC!) + monotonically keeps `ih_old`,
                #    with ZERO `.torrent` HTTP downloads!
                reqs_before_direct = len(requests_seen)
                prev_rec = {
                    "candidates": [{
                        "info_hash": ih_old,
                        "magnet": build_magnet(ih_old, "[OldSub] 星光少女 / Starlight [01-12][720p]"),
                        "title": "[OldSub] 星光少女 / Starlight [01-12][720p]",
                        "group": "OldSub",
                        "trackers": ["DMHY"],
                        "published": "2025-06-01",
                        "size_bytes": 2_000_000_000,
                        "seeders": 0,
                        "meta": {"is_pack": True},
                        "relevance": 1.0,
                        "first_seen": "2025-06-02",
                        "last_seen": "2025-06-02",
                    }]
                }
                aired_item = CatalogItem("bgm:9002", 9002, "星光少女", "Starlight", aliases=("Starlight",), platform="TV", year=2025, date="2025-04-05")
                rec_ok = await build_and_verify_item(clients=[cli], item=aired_item, existing_record=prev_rec, today=_dt.date(2026, 12, 28))
                self.assertEqual(rec_ok["status"], "ok")
                self.assertEqual({c["info_hash"] for c in rec_ok["candidates"]}, {ih_zh, ih_en, ih_dead, ih_old})
                self.assertFalse(any(".torrent" in r for r in requests_seen[reqs_before_direct:]))
                self.assertNotIn("boxset_probes", rec_ok)

                # 3. Franchise boxset when direct hits < 2 -> surgical 1 `.torrent` probe proves target file!
                reqs_before_box = len(requests_seen)
                box_item = CatalogItem(
                    "bgm:9003", 9003, "高达创战者 GM的逆袭", "ガンダムビルドファイターズ GMの逆襲",
                    aliases=("Gundam Build Fighters: GM's Counterattack",), platform="WEB", year=2017, date="2017-08-25",
                )
                rec_box = await build_and_verify_item(clients=[cli], item=box_item, today=_dt.date(2026, 12, 28))
                self.assertEqual(rec_box["status"], "ok")
                self.assertEqual(rec_box.get("boxset_probes"), 1)
                self.assertEqual(rec_box["candidates"][0]["info_hash"], ih_box)
                self.assertIn("GM no Gyakushuu", rec_box["candidates"][0]["boxset_proof"])
                self.assertTrue(any("900.torrent" in r for r in requests_seen[reqs_before_box:]))

        asyncio.run(_run())

    def test_18k_backfill_zero_collision_general_guards(self) -> None:
        # 1. Single-word Latin titles must NOT match unrelated multi-word or single-letter-suffixed titles
        self.assertLess(compute_title_relevance("[SubsPlease] Kyoufu Collector - 12 (1080p)", ["Collector"]), 0.55)
        self.assertLess(compute_title_relevance("[AkihitoSubs] Blend S [BD 1080p]", ["BLEND"]), 0.55)
        self.assertLess(compute_title_relevance("[Cleo] Fuyu no Sonata | Winter Sonata [720p]", ["SONATA"]), 0.55)
        self.assertLess(compute_title_relevance("[Cleo] 91 Days [BD 1080p]", ["DAYS"]), 0.55)
        self.assertLess(compute_title_relevance("[Judas] Magi (Seasons 1-2) [BD 1080p]", ["The Seasons"]), 0.55)
        self.assertGreaterEqual(compute_title_relevance("[Afro] Metropolis (2001) [BD 720p]", ["Metropolis"]), 0.90)

        # 2. Trailing Latin subtitle after CJK, dash subtitles, colon heads, and 3-word Latin completeness
        self.assertLess(compute_title_relevance("[雪飘][名探侦プリキュア！/名侦探光之美少女！][BDrip]", ["光之美少女 Max Heart"]), 0.55)
        self.assertNotIn("Resident Evil", build_strict_ref_titles(title="Resident Evil - Another Day", platform="其他"))
        self.assertLess(compute_title_relevance("[Okay-Subs] Little Witch Academia S1 (BD 1080p)", ["Little Witch Chappy"]), 0.55)
        self.assertLess(compute_title_relevance("[EMBER] Okitsura: Fell in Love with an Okinawan Girl [1080p]", ["The White Stripes: Fell in Love with a Girl"]), 0.55)

        # 3. Pure format affixes (`剧场版`, `スペシャル`, `パイロットフィルム`) never match alone
        self.assertLess(compute_title_relevance("[Prejudice-Studio] 剧场版「BanG Dream! Ave Mujica」", ["ICE〈劇場版〉"]), 0.55)
        self.assertLess(compute_title_relevance("[Leopard-Raws] 薄桜鬼 黎明録 放送直前スペシャル.ts", ["いちご100% スペシャル"]), 0.55)
        self.assertLess(compute_title_relevance("リボンの騎士 パイロットフィルム (DVD).avi", ["ルパン三世 パイロットフィルム"]), 0.55)

        # 4. Leading group tag, SEO `(检索:...)`, episode-title brackets, repeated chars, hyphenated short titles, & undated 其他
        self.assertLess(compute_title_relevance("[RAPE] Redo of Healer - 01 [1080p]", ["RAPE"]), 0.55)
        self.assertLess(compute_title_relevance("[搬运] 欢迎来到加帕里公园 01-12 (检索:兽娘动物园/动物朋友)", ["兽娘动物园"]), 0.55)
        self.assertLess(compute_title_relevance("【MCE】[异能的艾希斯][15(赤腕篇完结)][罪与罚 PART5][1080p]", ["罪与罚"]), 0.55)
        self.assertLess(compute_title_relevance("[Warui] Ultra Maniac - 05 (Enigma) [480]", ["Enigma"]), 0.55)
        self.assertLess(compute_title_relevance("【极影】某暗部的少女共栖 01-11", ["少女×少女×少女"]), 0.55)
        self.assertLess(compute_title_relevance("[Nii-sama] Kono Yo no Hate de Koi wo Utau Shoujo YU-NO - 01-26", ["YU-NO"]), 0.55)
        self.assertTrue(is_noise_release("萌王高清图包！[百变小樱/天使怪盗/幸运星]"))
        self.assertTrue(check_candidate_universal_gates(
            cand_title="Metropolis (BD 720p) [Afro]", platform="其他", anime_year=None, anime_date="",
            item_title="Metropolis", item_orig="Metropolis",
        ))

    def test_schema_v3_multi_kind_web_import_merge_verify_and_sqlite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mdir = root / "manifest"
            shards = mdir / "shards"
            shards.mkdir(parents=True)
            (mdir / "overrides.json").write_text(
                json.dumps({
                    "pins": {},
                    "blacklist_hashes": [],
                    "blacklist_by_item": {},
                    "blacklist_web_keys": [],
                    "blacklist_web_by_item": {"bgm:328609": ["bili_ugc:BV_BANNED"]},
                }),
                encoding="utf-8",
            )

            # Existing BT-only ok item, missing item, and unaired item (all Schema v2 -> auto-upgraded to v3)
            r_bt = _make_pool_record(item_id="bgm:328609", year=2022, date="2022-10-09", info_hash="1" * 40)
            r_bt["schema_version"] = 2
            r_miss = {
                "schema_version": 2,
                "id": "bgm:555001",
                "title": "独立短片",
                "orig": "Indie Short",
                "platform": "其他",
                "year": 2024,
                "date": "2024-05-01",
                "nsfw": False,
                "status": "missing",
                "checked_at": "2026-12-30T10:00:00Z",
                "queries": {},
                "candidates": [],
                "audit_notes": ["no_tracker_hits"],
                "reject_summary": {},
            }
            r_unaired = {
                "schema_version": 2,
                "id": "bgm:999001",
                "title": "未定档新番",
                "orig": "TBA Anime",
                "platform": "TV",
                "year": None,
                "date": "",
                "nsfw": False,
                "status": "unaired",
                "checked_at": "2026-12-30T10:00:00Z",
                "queries": {},
                "candidates": [],
                "audit_notes": ["unaired_skipped"],
                "reject_summary": {},
            }
            upsert_manifest_records(shards, {r_bt["id"]: r_bt, r_miss["id"]: r_miss, r_unaired["id"]: r_unaired})

            cat_map = {
                "bgm:328609": CatalogItem("bgm:328609", 328609, "孤独摇滚！", "ぼっち・ざ・ろっく！", platform="TV", year=2022, date="2022-10-09"),
                "bgm:555001": CatalogItem("bgm:555001", 555001, "独立短片", "Indie Short", platform="其他", year=2024, date="2024-05-01"),
                "bgm:999001": CatalogItem("bgm:999001", 999001, "未定档新番", "TBA Anime", platform="TV", year=None, date="", genres=("未定档",)),
            }

            # Build miniature video_links.db matching anime-recall-lab schema
            vdb = root / "video_links.db"
            conn = sqlite3.connect(str(vdb))
            conn.execute(
                """
                CREATE TABLE links (
                    item_id TEXT NOT NULL, source_key TEXT NOT NULL, bgm_id INTEGER NOT NULL,
                    platform TEXT NOT NULL, kind TEXT NOT NULL, source_tier TEXT NOT NULL,
                    access_tier TEXT NOT NULL, stage TEXT NOT NULL, url_primary TEXT NOT NULL,
                    segments_json TEXT NOT NULL, title TEXT NOT NULL, channel TEXT NOT NULL,
                    matched_eps INTEGER NOT NULL, expected_eps INTEGER NOT NULL,
                    quality_height INTEGER, audio_lang TEXT, region_json TEXT,
                    ttl_class TEXT NOT NULL, score REAL NOT NULL, evidence_json TEXT NOT NULL,
                    verified_at INTEGER NOT NULL, PRIMARY KEY (item_id, source_key)
                )
                """
            )
            rows = [
                ("bgm:328609", "bili_pgc:ss43164", 328609, "bilibili", "bili_pgc", "PGC", "vip_pgc", "stage1_pgc",
                 "https://www.bilibili.com/bangumi/play/ss43164", '[["https://www.bilibili.com/bangumi/play/ss43164",[[0,0]]]]',
                 "孤独摇滚！", "哔哩哔哩番剧", 12, 12, 1080, "ja", None, "long_term", 180.0, "{}", 1798642360),
                ("bgm:328609", "bili_ugc:BV_BANNED", 328609, "bilibili", "bili_ugc_single", "T3", "free_public", "stage3_bili_t123",
                 "https://www.bilibili.com/video/BV_BANNED", '[["https://www.bilibili.com/video/BV_BANNED",[[0,1400]]]]',
                 "Banned UGC", "BadUP", 1, 12, 720, "ja", None, "volatile", 50.0, "{}", 1798642360),
                ("bgm:555001", "yt_vid:abc123XYZ00", 555001, "youtube", "yt_video", "YT_OFFICIAL", "free_public", "stage4_official_site",
                 "https://www.youtube.com/watch?v=abc123XYZ00", '[["https://www.youtube.com/watch?v=abc123XYZ00",[[0,360]]]]',
                 "Indie Short Official", "OfficialCh", 1, 1, 1080, "ja", None, "long_term", 150.0, "{}", 1798642360),
                ("bgm:999001", "yt_vid:leakedPV000", 999001, "youtube", "yt_video", "DIRECT", "free_public", "stage1_dump_direct",
                 "https://www.youtube.com/watch?v=leakedPV000", '[["https://www.youtube.com/watch?v=leakedPV000",[[0,90]]]]',
                 "TBA PV", "StudioCh", 1, 1, 1080, "ja", None, "long_term", 120.0, "{}", 1798642360),
            ]
            conn.executemany("INSERT INTO links VALUES (" + ",".join(["?"] * 21) + ")", rows)
            conn.commit()
            conn.close()

            st = import_web_links_to_manifest(mdir, vdb, catalog_by_id=cat_map, today=_dt.date(2026, 12, 31))
            self.assertEqual(st["imported_items"], 2)
            self.assertEqual(st["imported_links"], 2)  # BV_BANNED filtered by overrides, bgm:999001 skipped as unaired!
            self.assertEqual(st["newly_ok_items"], 1)  # bgm:555001 flipped missing -> ok!
            self.assertEqual(st["multi_source_items"], 1)  # bgm:328609 has both BT + Bili!
            self.assertEqual(st["skipped_unaired"], 1)

            # Verify strict offline audit passes with 0 errors and tracks multi-kind counts
            rep = verify_manifest(mdir, today=_dt.date(2026, 12, 31), catalog_by_id=cat_map)
            self.assertTrue(rep.ok, f"Unexpected errors: {rep.errors}")
            self.assertEqual(rep.stats["ok"], 2)
            self.assertEqual(rep.stats["ok_with_bt"], 1)
            self.assertEqual(rep.stats["ok_with_web"], 2)
            self.assertEqual(rep.stats["ok_with_bt_and_web"], 1)
            self.assertEqual(rep.stats["total_web_sources"], 2)

            # Compile unified SQLite & check `items`, `web_sources`, and `all_sources` view
            db_out = root / "dist" / "anime_pool.db"
            cstats = compile_sqlite(mdir, db_out)
            self.assertEqual(cstats["ok_items"], 2)
            self.assertEqual(cstats["total_candidates"], 1)
            self.assertEqual(cstats["total_web_sources"], 2)
            self.assertEqual(cstats["items_with_both"], 1)

            c2 = sqlite3.connect(str(db_out))
            try:
                all_rows = c2.execute("SELECT item_id, platform, kind, source_key FROM all_sources ORDER BY item_id, platform").fetchall()
                self.assertEqual(
                    all_rows,
                    [
                        ("bgm:328609", "bilibili", "bili_pgc", "bili_pgc:ss43164"),
                        ("bgm:328609", "bt", "bt_pack", "1" * 40),
                        ("bgm:555001", "youtube", "yt_video", "yt_vid:abc123XYZ00"),
                    ],
                )
            finally:
                c2.close()

            # Ensure verifier catches bad web URL, malformed segments, and unaired web leak
            bad_rec = {
                **r_unaired,
                "schema_version": SCHEMA_VERSION,
                "web_sources": [{"source_key": "yt:1", "platform": "youtube", "kind": "yt_video", "access_tier": "free_public", "url": "https://evil.example/v", "segments": []}],
            }
            upsert_manifest_records(shards, {bad_rec["id"]: bad_rec})
            bad_rep = verify_manifest(mdir, today=_dt.date(2026, 12, 31), catalog_by_id=cat_map)
            self.assertFalse(bad_rep.ok)
            self.assertIn("unaired_has_web_sources", {e.code for e in bad_rep.errors})

    def test_update_catalog_from_bangumi_archive_and_web_matcher(self) -> None:
        import zipfile
        from anime_index_bot.catalog import update_catalog_from_bangumi_archive, write_catalog_jsonl
        from anime_index_bot.web_sync import WebTitleCatalog, audit_danmaku_xml

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cat_out = root / "catalog.jsonl.gz"
            existing_item = CatalogItem(
                id="bgm:100",
                bgm_id=100,
                title="旧番",
                orig="OldAnime",
                aliases=("CustomAlias",),
                platform="TV",
                year=2020,
                date="2020-04-01",
            )
            write_catalog_jsonl([existing_item], cat_out)

            # Build tiny mock bangumi/Archive zip with 1 JP anime, 1 updated existing, 1 CN non-JP anime, 1 book
            zpath = root / "dump-2026-12-29.zip"
            rows = [
                {"id": 100, "type": 2, "name": "OldAnime", "name_cn": "旧番重制", "platform": 1, "date": "2020-04-01", "nsfw": False, "meta_tags": ["日本", "科幻"], "infobox": "|别名={\n[OldAlias]\n}"},
                {"id": 400602, "type": 2, "name": "葬送のフリーレン", "name_cn": "葬送的芙莉莲", "platform": 1, "date": "2023-09-29", "nsfw": False, "meta_tags": ["日本", "奇幻"]},
                {"id": 400603, "type": 2, "name": "葬送のフリーレン 第2期", "name_cn": "葬送的芙莉莲 第二季", "platform": 1, "date": "2026-01-16", "nsfw": False, "meta_tags": ["日本", "奇幻"]},
                {"id": 999001, "type": 2, "name": "FutureAnime", "name_cn": "未来新番", "platform": 1, "date": "2027-07-01", "nsfw": False, "meta_tags": ["日本"]},
                {"id": 888001, "type": 2, "name": "国漫测试", "name_cn": "国漫测试", "platform": 5, "date": "2024-01-01", "nsfw": False, "meta_tags": ["中国"]},
                {"id": 777001, "type": 1, "name": "NotAnimeBook", "name_cn": "漫画", "platform": 1, "date": "2024-01-01", "nsfw": False, "meta_tags": ["日本"]},
            ]
            with zipfile.ZipFile(zpath, "w") as zf:
                zf.writestr("subject.jsonlines", "\n".join(json.dumps(r, ensure_ascii=False) for r in rows))

            st = update_catalog_from_bangumi_archive(cat_out, archive_path=zpath)
            self.assertEqual(st["added"], 3)  # 400602, 400603, 999001 (888001 non-JP & 777001 book dropped!)
            self.assertEqual(st["updated"], 1)  # bgm:100 updated while keeping CustomAlias
            loaded = {it.id: it for it in load_catalog(cat_out)}
            self.assertIn("CustomAlias", loaded["bgm:100"].aliases)
            self.assertIn("OldAlias", loaded["bgm:100"].aliases)
            self.assertNotIn("bgm:888001", loaded)

            # Test competitive WebTitleCatalog matching & strict zero-FP guards
            matcher = WebTitleCatalog(
                list(loaded.values()),
                extra_aliases_by_bgm={400602: ["葬送的芙莉蓮"]},
                today=_dt.date(2026, 12, 31),
            )
            # Traditional Chinese TW title -> S1
            m1 = matcher.match_title("葬送的芙莉蓮｜Muse木棉花 動畫 線上看")
            self.assertIsNotNone(m1)
            self.assertEqual(m1[0].bgm_id, 400602)
            # Explicit Season 2 -> S2
            m2 = matcher.match_title("【1080P】葬送的芙莉莲 第二季 全集")
            self.assertIsNotNone(m2)
            self.assertEqual(m2[0].bgm_id, 400603)
            # PV/Trailer veto -> None
            self.assertIsNone(matcher.match_title("葬送的芙莉莲 正式预告 PV"))
            # Future 2027 anime -> NEVER matched
            self.assertIsNone(matcher.match_title("未来新番 全12话"))

            # Test danmaku minefield veto
            ok_dm, vetos = audit_danmaku_xml(b"<i><d>good</d><d>nice</d></i>")
            self.assertTrue(ok_dm)
            self.assertEqual(vetos, [])
            bad_dm, vetos2 = audit_danmaku_xml("<i><d>怎么加速了</d><d>真的加速了受不了</d></i>".encode("utf-8"))
            self.assertFalse(bad_dm)
            self.assertTrue(any(v.startswith("speed_altered:") for v in vetos2))

    def test_bili_self_healing_watermarks_and_health_watchdog(self) -> None:
        from anime_index_bot.web_sync import (
            BangumiDataIndex,
            compute_adaptive_pgc_pages,
            load_sync_state,
            save_sync_state,
            sync_bilibili_incremental,
        )

        # Import ops/health_check.py directly
        ops_dir = str(Path(__file__).resolve().parent.parent / "ops")
        if ops_dir not in sys.path:
            sys.path.insert(0, ops_dir)
        import health_check as hc

        # 1. Adaptive PGC page scaling on multi-day outages
        t_now = 1_800_000_000
        self.assertEqual(compute_adaptive_pgc_pages(12, t_now - 86400, t_now), 12)
        self.assertEqual(compute_adaptive_pgc_pages(12, t_now - 15 * 86400, t_now), 34)
        self.assertEqual(compute_adaptive_pgc_pages(12, t_now - 90 * 86400, t_now), 60)

        # 2. Multi-page UP catch-up across a 15-day outage (video pushed to Page 2!) + mid-run 412 safety
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mdir = root / "manifest"
            (mdir / "shards").mkdir(parents=True)
            (mdir / "sources").mkdir(parents=True)
            ups_file = mdir / "sources" / "bili_ups.json"
            ups_file.write_text(
                json.dumps(
                    {
                        "version": 1,
                        "ups": [
                            {"mid": 1001, "name": "HighVolUP", "tier": "T3_STRUCTURED_REUPLOAD"},
                            {"mid": 2002, "name": "SecondUP", "tier": "T2_CLEAN_ARCHIVE"},
                        ],
                    }
                ),
                encoding="utf-8",
            )
            state_file = root / "state.json"
            wm_before = t_now - 15 * 86400
            save_sync_state(
                state_file,
                {
                    "version": 1,
                    "bili_pgc_last_ok_ts": wm_before,
                    "up_watermarks": {"1001": wm_before, "2002": wm_before + 10},
                },
            )

            cat_items = [
                CatalogItem(
                    id="bgm:400602",
                    bgm_id=400602,
                    title="葬送的芙莉莲",
                    orig="葬送のフリーレン",
                    platform="TV",
                    year=2023,
                    date="2023-09-29",
                ),
            ]
            empty_bd = BangumiDataIndex({}, {}, {}, {})

            class _FakeBili:
                def __init__(self, *, trip_on_mid: int | None = None) -> None:
                    self.http_calls = 0
                    self.breaker_tripped = False
                    self.breaker_reason = ""
                    self.trip_on_mid = trip_on_mid
                    self.scanned_order: list[int] = []
                    self.space_pages_fetched: list[tuple[int, int]] = []

                def init_nav(self) -> bool:
                    self.http_calls += 1
                    return True

                def pgc_index_page(self, **kwargs: object) -> dict:
                    self.http_calls += 1
                    return {"list": [], "has_next": False}

                def space_videos_page(self, mid: int, *, page: int = 1, ps: int = 30) -> list[dict]:
                    self.http_calls += 1
                    if page == 1:
                        self.scanned_order.append(mid)
                    self.space_pages_fetched.append((mid, page))
                    if self.trip_on_mid == mid:
                        self.breaker_tripped = True
                        self.breaker_reason = "HTTP 412"
                        return []
                    if mid == 1001 and page == 1:
                        # 30 non-matching newer videos uploaded during outage (all > wm_before)
                        return [
                            {"bvid": f"BV1noise00{i:02d}", "title": f"无关日常合集 {i}", "length": "25:00", "created": t_now - i * 100}
                            for i in range(30)
                        ]
                    if mid == 1001 and page == 2:
                        # Target anime pushed to Page 2 during outage, followed by an old video <= wm_before!
                        return [
                            {"bvid": "BV1frieren99", "title": "葬送的芙莉莲 全28话合集", "length": "420:00", "created": wm_before + 500},
                            {"bvid": "BV1old000001", "title": "葬送的芙莉莲 旧档", "length": "420:00", "created": wm_before - 100},
                        ]
                    return []

                def video_view(self, bvid: str) -> dict:
                    self.http_calls += 1
                    return {
                        "owner": {"name": "HighVolUP"},
                        "pages": [
                            {"page": 1, "cid": 111, "duration": 1440, "part": "EP01"},
                            {"page": 2, "cid": 112, "duration": 1440, "part": "EP02"},
                        ],
                    }

                def danmaku_xml(self, cid: int) -> bytes:
                    return "<i><d>好看</d></i>".encode("utf-8")

            # Run 1: UP 1001 catches up across Page 1 -> Page 2; UP 2002 trips 412!
            fake1 = _FakeBili(trip_on_mid=2002)
            by_item, st1 = sync_bilibili_incremental(
                mdir,
                cat_items,
                ups_file=ups_file,
                state_file=state_file,
                pgc_pages=12,
                max_catchup_pages=6,
                today=_dt.date(2026, 12, 31),
                now_ts=t_now,
                bili_client=fake1,
                bangumi_data=empty_bd,
            )
            self.assertEqual(st1["pgc_pages_used"], 34)  # auto-scaled for 15-day gap!
            self.assertIn("bgm:400602", by_item)  # caught video on Page 2!
            self.assertEqual(st1["catchup_extra_pages"], 1)
            self.assertTrue(st1["breaker_tripped"])
            self.assertEqual(st1["ups_completed"], 1)
            saved1 = load_sync_state(state_file)
            self.assertEqual(saved1["up_watermarks"]["1001"], t_now)  # advanced cleanly
            self.assertEqual(saved1["up_watermarks"]["2002"], wm_before + 10)  # preserved!

            # Run 2 (next day after 412 clears): UP 2002 MUST run FIRST (starvation-free!), UP 1001 early-stops on Page 1!
            fake2 = _FakeBili(trip_on_mid=None)
            _, st2 = sync_bilibili_incremental(
                mdir,
                cat_items,
                ups_file=ups_file,
                state_file=state_file,
                pgc_pages=12,
                max_catchup_pages=6,
                today=_dt.date(2026, 12, 31),
                now_ts=t_now + 3600,
                bili_client=fake2,
                bangumi_data=empty_bd,
            )
            self.assertEqual(fake2.scanned_order, [2002, 1001])  # interrupted UP runs first!
            self.assertEqual(st2["catchup_extra_pages"], 0)  # UP 1001 stopped on Page 1!
            self.assertEqual(st2["ups_completed"], 2)

        # 3. Health watchdog evaluations (stale offline, auth_expired, streak threshold, recovery)
        now_dt = _dt.datetime(2026, 12, 31, 12, 0, tzinfo=_dt.timezone.utc)
        healthy = {
            "updated_at_utc": "2026-12-31T08:00:00Z",
            "overall_status": "ok",
            "bili": {"status": "ok", "is_login": True, "consecutive_fails": 0},
            "sukebei": {"status": "ok", "consecutive_fails": 0, "health_detail": "HTTP 200"},
        }
        self.assertEqual(hc.evaluate_oldpc_health(healthy, now_utc=now_dt), [])

        # Single transient sukebei blip should NOT trigger noisy alert
        transient = {**healthy, "sukebei": {"status": "proxy_unhealthy", "consecutive_fails": 1, "health_detail": "EOF"}}
        self.assertEqual(hc.evaluate_oldpc_health(transient, now_utc=now_dt), [])

        # Expired cookie + 72h offline + 2x sukebei fail + failed YT workflow -> all 4 alerts fire!
        degraded = {
            "updated_at_utc": "2026-12-28T10:00:00Z",
            "overall_status": "degraded",
            "bili": {"status": "auth_expired", "is_login": False, "consecutive_fails": 1},
            "sukebei": {"status": "proxy_unhealthy", "consecutive_fails": 2, "health_detail": "EOF"},
        }
        al = hc.evaluate_oldpc_health(degraded, now_utc=now_dt)
        al.extend(hc.evaluate_workflow_runs({"sync-youtube.yml": {"conclusion": "failure", "html_url": "https://example/run/1"}}))
        codes = {a.code for a in al}
        self.assertEqual(codes, {"oldpc_offline", "bili_auth_expired", "sukebei_proxy_unhealthy", "workflow_failed:sync-youtube.yml"})

    def test_schema_v4_episode_catalog_bt_files_web_ep_map_and_sqlite(self) -> None:
        import zipfile
        from anime_index_bot.episode_resolver import parse_bili_pgc_season_ep_map
        from anime_index_bot.episodes import (
            EpisodeEntry,
            extract_episode_key,
            load_episode_catalog,
            map_torrent_files_to_episodes,
            parse_bangumi_episodes_zip,
            write_episode_catalog,
        )

        # 1. Precision ep_key extractor guards
        self.assertEqual(extract_episode_key("[LoliHouse] 葬送的芙莉莲 - 13 [WebRip 1080p HEVC-10bit][ABC12345].mkv"), "13")
        self.assertEqual(extract_episode_key("Frieren.S01E12.5.1080p.WEB-DL.mkv"), "12.5")
        self.assertEqual(extract_episode_key("86 -Eighty Six- - 05 [1080p].mkv", title_ignore_nums={"86"}), "5")
        self.assertEqual(extract_episode_key("葬送的芙莉莲 第01话 冒险的终点"), "1")
        self.assertEqual(extract_episode_key("[BeanSub] Title [SP02][1080p].mkv"), "sp:2")
        self.assertEqual(extract_episode_key("Frieren Ep 01-04 Marathon.mp4"), "1-4")
        self.assertIsNone(extract_episode_key("[LoliHouse] Title - NCOP01 [1080p].mkv"))
        self.assertIsNone(extract_episode_key("葬送的芙莉莲 正式预告 PV2"))

        # 2. Bangumi episode.jsonlines parsing + BT multi-file mapping + Season-2 offset + subfolder filtering
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mdir = root / "manifest"
            shards = mdir / "shards"
            shards.mkdir(parents=True)

            zpath = root / "dump.zip"
            ep_rows = [
                {"id": 1001 + i, "subject_id": 400602, "type": 0, "sort": i + 1, "name": f"Ep {i+1}", "name_cn": f"第{i+1}话", "airdate": "2023-10-01", "duration": "00:24:00"}
                for i in range(13)
            ] + [
                {"id": 1999, "subject_id": 400602, "type": 2, "sort": 1, "name": "OP1", "name_cn": "", "airdate": "", "duration": "01:30"},  # OP ignored!
            ]
            with zipfile.ZipFile(zpath, "w") as zf:
                zf.writestr("episode.jsonlines", "\n".join(json.dumps(r, ensure_ascii=False) for r in ep_rows))

            parsed_eps = parse_bangumi_episodes_zip(zpath, allowed_bgm_ids={400602})
            self.assertEqual(len(parsed_eps["bgm:400602"]), 13)
            ep_out = mdir / "catalog_episodes.jsonl.gz"
            write_episode_catalog(parsed_eps, ep_out)
            reloaded_eps = load_episode_catalog(ep_out)
            self.assertEqual(reloaded_eps["bgm:400602"][12].key, "13")
            self.assertEqual(reloaded_eps["bgm:400602"][0].duration_sec, 1440)

            # Build real bencoded .torrent with 13 episodes + NCOP + Season 2 folder (must exclude NCOP & Season 2!)
            t_files = [
                {b"length": 400_000_000, b"path": [b"Season 1", f"Frieren - {i:02d} [1080p].mkv".encode()]}
                for i in range(1, 14)
            ] + [
                {b"length": 80_000_000, b"path": [b"Season 1", b"NCOP01.mkv"]},
                {b"length": 400_000_000, b"path": [b"Season 2", b"Frieren S2 - 01 [1080p].mkv"]},
                {b"length": 50_000, b"path": [b"Season 1", b"Frieren - 01.ass"]},
            ]
            raw_t, ih = _make_torrent({b"name": b"Frieren", b"piece length": 262144, b"pieces": b"\x00" * 20, b"files": t_files})
            tc = verify_torrent_bytes(raw_t, expected_info_hash=ih)
            self.assertTrue(tc.passed)

            cat_item = CatalogItem(id="bgm:400602", bgm_id=400602, title="葬送的芙莉莲", orig="葬送のフリーレン", platform="TV", year=2023, date="2023-09-29")
            mapped_files = map_torrent_files_to_episodes(tc, item=cat_item, episodes=reloaded_eps["bgm:400602"])
            self.assertEqual(len(mapped_files), 13)
            self.assertEqual(mapped_files[0][0], "1")
            self.assertEqual(mapped_files[12][0], "13")
            self.assertEqual(mapped_files[12][1], 12)
            self.assertEqual(mapped_files[12][2], "Season 1/Frieren - 13 [1080p].mkv")

            # Bilibili PGC covers ONLY Ep 1-12 (Ep 1 free, Ep 2-12 VIP; Ep 13 missing on Bilibili -> BT fills Ep 13!)
            pgc_res = {
                "episodes": [
                    {"id": 700000 + i, "title": str(i), "long_title": f"第{i}话", "duration": 1440000, "status": 2 if i == 1 else 13, "badge": "" if i == 1 else "会员"}
                    for i in range(1, 13)
                ]
            }
            pgc_ep_map = parse_bili_pgc_season_ep_map(pgc_res)
            self.assertEqual(len(pgc_ep_map), 12)
            self.assertEqual(pgc_ep_map["1"]["access_tier"], "free_public")
            self.assertEqual(pgc_ep_map["2"]["access_tier"], "vip_pgc")
            self.assertNotIn("13", pgc_ep_map)

            # Movie PGC with multi-dub tracks (`日配`/`中配`) maps preferred original audio to ep_key="1"
            movie_dub_map = parse_bili_pgc_season_ep_map(
                {
                    "episodes": [
                        {"id": 880001, "title": "中配", "long_title": "", "duration": 6000000, "status": 13, "badge": "会员"},
                        {"id": 880002, "title": "日配", "long_title": "", "duration": 6000000, "status": 13, "badge": "会员"},
                    ]
                }
            )
            self.assertEqual(list(movie_dub_map.keys()), ["1"])
            self.assertEqual(movie_dub_map["1"]["url"], "https://www.bilibili.com/bangumi/play/ep880002")
            self.assertEqual(movie_dub_map["1"]["access_tier"], "vip_pgc")

            rec = _make_pool_record(
                item_id="bgm:400602",
                title="葬送的芙莉莲",
                orig="葬送のフリーレン",
                year=2023,
                date="2023-09-29",
                info_hash=ih,
                release_title="[LoliHouse] 葬送的芙莉莲 / Sousou no Frieren [01-13 合集][1080p]",
                published="2023-12-30",
            )
            rec["candidates"][0]["files"] = mapped_files
            rec["web_sources"] = [
                {
                    "source_key": "bili_pgc:ss46123",
                    "platform": "bilibili",
                    "kind": "bili_pgc",
                    "source_tier": "PGC",
                    "access_tier": "vip_pgc",
                    "stage": "stage1_pgc",
                    "url": "https://www.bilibili.com/bangumi/play/ss46123",
                    "segments": [["https://www.bilibili.com/bangumi/play/ss46123", [[0, 0]]]],
                    "ep_map": pgc_ep_map,
                    "title": "葬送的芙莉莲",
                    "channel": "bilibili官方番剧",
                    "eps": [12, 13],
                    "height": 1080,
                    "ttl": "long_term",
                    "score": 125.0,
                    "first_seen": "2026-12-31",
                    "last_seen": "2026-12-31",
                }
            ]
            upsert_manifest_records(shards, {rec["id"]: rec})

            # Strict verifier must PASS and track v4 counts
            rep = verify_manifest(mdir, today=_dt.date(2026, 12, 31), catalog_by_id={cat_item.id: cat_item})
            self.assertTrue(rep.ok, f"Unexpected errors: {rep.errors}")
            self.assertEqual(rep.stats["bt_candidates_with_files"], 1)
            self.assertEqual(rep.stats["bt_mapped_files_total"], 13)
            self.assertEqual(rep.stats["web_sources_with_ep_map"], 1)
            self.assertEqual(rep.stats["web_mapped_episodes_total"], 12)

            # Compile Schema v4 SQLite and verify exact per-episode mixed-source queries!
            db_out = root / "dist" / "anime_pool.db"
            cst = compile_sqlite(mdir, db_out)
            self.assertEqual(cst["total_episodes"], 13)
            self.assertEqual(cst["episodes_with_sources"], 13)
            self.assertEqual(cst["total_episode_sources"], 25)  # 12 bili + 13 bt

            conn = sqlite3.connect(str(db_out))
            try:
                # Ep 1: free Bilibili ep700001 first (ord=0), then exact BT file (ord=1)
                ep1 = conn.execute(
                    "SELECT platform, access_tier, url, file_index, file_path FROM episode_sources WHERE item_id='bgm:400602' AND ep_key='1' ORDER BY ord"
                ).fetchall()
                self.assertEqual(len(ep1), 2)
                self.assertEqual(ep1[0], ("bilibili", "free_public", "https://www.bilibili.com/bangumi/play/ep700001", None, ""))
                self.assertEqual(ep1[1][0], "bt")
                self.assertEqual(ep1[1][3], 0)
                self.assertEqual(ep1[1][4], "Season 1/Frieren - 01 [1080p].mkv")

                # Ep 13: missing on Bilibili -> ONLY exact BT file_index=12 + file_path!
                ep13 = conn.execute(
                    "SELECT platform, info_hash, file_index, file_path, size_bytes FROM episode_sources WHERE item_id='bgm:400602' AND ep_key='13' ORDER BY ord"
                ).fetchall()
                self.assertEqual(ep13, [("bt", ih, 12, "Season 1/Frieren - 13 [1080p].mkv", 400_000_000)])

                ep13_meta = conn.execute(
                    "SELECT has_bt, has_bili, has_yt, source_count FROM episodes WHERE item_id='bgm:400602' AND ep_key='13'"
                ).fetchone()
                self.assertEqual(ep13_meta, (1, 0, 0, 1))
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
