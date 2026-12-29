"""Minimal pure-stdlib BitTorrent bencode decoder/encoder with cryptographic `SHA1(raw_info)`
verification, raw video file listing, and BDMV/ISO disc-dump rejection.

Used ONLY for surgical `--boxset-probe` checks when an anime has <2 direct matches and an
ambiguous franchise boxset requires file-list proof. Zero episode-sorting or subtitle-pairing
bloat (kept out of the static public full pool `全表`).
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any

VIDEO_EXTS: frozenset[str] = frozenset({
    ".mp4", ".mkv", ".webm", ".m4v", ".mov", ".avi", ".ts", ".m2ts", ".flv",
    ".rmvb", ".rm", ".wmv", ".ogm", ".mpg", ".mpeg",
})
DISC_IMAGE_EXTS: frozenset[str] = frozenset({".iso", ".img", ".mds", ".mdf"})

MIN_VIDEO_BYTES: int = 15 * 1024 * 1024        # 15 MiB minimum playable video payload
MAX_M2TS_DUMP_BYTES: int = 60 * 1024**3        # 60 GiB raw .m2ts disc dump threshold

_DISC_DIR_RE = re.compile(r"(?:^|/)(?:BDMV|VIDEO_TS|CERTIFICATE|BDISO|DVDISO)(?:/|$)", re.I)
_EXTRA_RE = re.compile(
    r"(?:(?<![A-Za-z0-9])(?:NCOP\d*|NCED\d*|Clean[_\s-]?(?:OP|ED)\d*|OP\d*|ED\d*|PV\d*|CM\d*|Menu\d*"
    r"|TV[_\s-]?Spot\d*|Web[_\s-]?Preview\d*|Creditless|Preview|Trailer|Bonus|Teaser)(?![A-Za-z0-9])"
    r"|特典|映像特典|预告|預告|无字幕OP|无字幕ED|無字幕OP|無字幕ED)",
    re.I,
)
_EXTRA_DIR_RE = re.compile(
    r"(?:^|/)(?:SPs?|Specials?|Extras?|Bonus|Menus?|NCOP|NCED|PVs?|CMs?|CDs?|Scans?|特典|映像特典)(?:/|$)",
    re.I,
)


class BencodeError(ValueError):
    """Raised when raw bytes are not valid bencode."""


def bencode_encode(obj: Any) -> bytes:
    """Canonical bencode encoder (for deterministic serialization and tests)."""
    if isinstance(obj, bool):
        return b"i1e" if obj else b"i0e"
    if isinstance(obj, int):
        return f"i{obj}e".encode("ascii")
    if isinstance(obj, (bytes, bytearray)):
        b = bytes(obj)
        return f"{len(b)}:".encode("ascii") + b
    if isinstance(obj, str):
        b = obj.encode("utf-8")
        return f"{len(b)}:".encode("ascii") + b
    if isinstance(obj, (list, tuple)):
        return b"l" + b"".join(bencode_encode(x) for x in obj) + b"e"
    if isinstance(obj, dict):
        items = sorted(
            ((k if isinstance(k, bytes) else str(k).encode("utf-8"), v) for k, v in obj.items()),
            key=lambda pair: pair[0],
        )
        out = bytearray(b"d")
        for kb, v in items:
            out.extend(bencode_encode(kb))
            out.extend(bencode_encode(v))
        out.extend(b"e")
        return bytes(out)
    raise BencodeError(f"unsupported bencode type: {type(obj).__name__}")


def _bdecode_one(
    data: bytes,
    pos: int,
    depth: int,
    info_span_box: list[tuple[int, int]],
) -> tuple[Any, int]:
    if depth > 64:
        raise BencodeError("bencode nesting too deep")
    n = len(data)
    if pos >= n:
        raise BencodeError("unexpected EOF in bencode")

    ch = data[pos : pos + 1]
    if ch == b"i":
        end = data.find(b"e", pos + 1)
        if end < 0 or end == pos + 1:
            raise BencodeError("invalid integer")
        try:
            return int(data[pos + 1 : end]), end + 1
        except ValueError as exc:
            raise BencodeError("invalid integer") from exc

    if ch == b"l":
        pos += 1
        out_list: list[Any] = []
        while pos < n and data[pos : pos + 1] != b"e":
            item, pos = _bdecode_one(data, pos, depth + 1, info_span_box)
            out_list.append(item)
        if pos >= n or data[pos : pos + 1] != b"e":
            raise BencodeError("unterminated list")
        return out_list, pos + 1

    if ch == b"d":
        pos += 1
        out_dict: dict[bytes, Any] = {}
        while pos < n and data[pos : pos + 1] != b"e":
            k, pos = _bdecode_one(data, pos, depth + 1, info_span_box)
            if not isinstance(k, bytes):
                raise BencodeError("dictionary key must be bytes")
            val_start = pos
            v, pos = _bdecode_one(data, pos, depth + 1, info_span_box)
            if depth == 0 and k == b"info" and not info_span_box:
                info_span_box.append((val_start, pos))
            out_dict[k] = v
        if pos >= n or data[pos : pos + 1] != b"e":
            raise BencodeError("unterminated dict")
        return out_dict, pos + 1

    if b"0" <= ch <= b"9":
        colon = data.find(b":", pos)
        if colon < 0 or not data[pos:colon].isdigit():
            raise BencodeError("invalid byte string length")
        length = int(data[pos:colon])
        start = colon + 1
        end = start + length
        if end > n:
            raise BencodeError("truncated byte string")
        return data[start:end], end

    raise BencodeError(f"unexpected bencode token {ch!r} at offset {pos}")


def bdecode_with_info_span(data: bytes) -> tuple[dict[bytes, Any], tuple[int, int] | None]:
    """Decode `.torrent` bytes and return `(root_dict, (info_start, info_end))` for exact `SHA1(raw_info)`."""
    if not data or data[:1] != b"d":
        raise BencodeError("torrent must start with bencode dict 'd'")
    span_box: list[tuple[int, int]] = []
    root, _ = _bdecode_one(data, 0, 0, span_box)
    if not isinstance(root, dict):
        raise BencodeError("torrent root is not a dictionary")
    return root, (span_box[0] if span_box else None)


def _btext(raw: Any) -> str:
    if not isinstance(raw, (bytes, bytearray)):
        return str(raw)
    b = bytes(raw)
    for enc in ("utf-8", "gb18030", "shift_jis", "big5"):
        try:
            return b.decode(enc)
        except UnicodeDecodeError:
            continue
    return b.decode("utf-8", "replace")


def _file_ext(path: str) -> str:
    leaf = path.replace("\\", "/").rsplit("/", 1)[-1]
    dot = leaf.rfind(".")
    return leaf[dot:].lower() if dot >= 0 else ""


def _is_extra_video(path: str) -> bool:
    norm = path.replace("\\", "/")
    dir_part, _, leaf = norm.rpartition("/")
    return bool((dir_part and _EXTRA_DIR_RE.search(dir_part)) or _EXTRA_RE.search(leaf))


def _walk_v2_file_tree(tree: dict[bytes, Any], prefix: list[str], out: list[dict[str, Any]]) -> None:
    for raw_name in sorted(tree.keys()):
        node = tree[raw_name]
        if not isinstance(node, dict):
            continue
        if b"" in node and isinstance(node[b""], dict):
            rel = "/".join([*prefix, _btext(raw_name)])
            out.append({"index": len(out), "path": rel, "size": int(node[b""].get(b"length") or 0), "is_padding": False})
        else:
            _walk_v2_file_tree(node, [*prefix, _btext(raw_name)], out)


def extract_raw_files(info: dict[bytes, Any]) -> list[dict[str, Any]]:
    """Extract 0-based file records (skipping BEP-47 padding files cleanly via `is_padding`)."""
    root_name = _btext(info.get(b"name.utf-8") or info.get(b"name") or "")
    out: list[dict[str, Any]] = []
    if isinstance(info.get(b"files"), list):
        for idx, entry in enumerate(info[b"files"]):
            if not isinstance(entry, dict):
                continue
            parts = [_btext(p) for p in (entry.get(b"path.utf-8") or entry.get(b"path") or [])]
            rel = "/".join(parts) if parts else f"file_{idx}"
            attr = entry.get(b"attr")
            is_pad = (isinstance(attr, bytes) and b"p" in attr) or rel.startswith(".pad/") or "/.pad/" in rel
            out.append({"index": idx, "path": rel, "size": max(0, int(entry.get(b"length") or 0)), "is_padding": is_pad})
    elif b"length" in info:
        out.append({"index": 0, "path": root_name or "video.mkv", "size": max(0, int(info.get(b"length") or 0)), "is_padding": False})
    elif isinstance(info.get(b"file tree"), dict):
        _walk_v2_file_tree(info[b"file tree"], [], out)
    return out


def detect_disc_dump(raw_files: list[dict[str, Any]], root_name: str = "") -> bool:
    """Return True if torrent represents raw BDMV / BDISO / DVDISO disc image instead of encoded video."""
    if root_name and re.search(r"\b(?:BDMV|BDISO|DVDISO)\b", root_name, re.I):
        return True
    m2ts_bytes = 0
    total_video_bytes = 0
    for f in raw_files:
        if f.get("is_padding"):
            continue
        p = str(f.get("path") or "").replace("\\", "/")
        ext = _file_ext(p)
        sz = int(f.get("size") or 0)
        if ext in DISC_IMAGE_EXTS or _DISC_DIR_RE.search(p):
            return True
        if ext in VIDEO_EXTS:
            total_video_bytes += sz
            if ext == ".m2ts":
                m2ts_bytes += sz
    if m2ts_bytes > MAX_M2TS_DUMP_BYTES:
        return True
    return m2ts_bytes > 0 and total_video_bytes > MAX_M2TS_DUMP_BYTES and m2ts_bytes >= int(total_video_bytes * 0.7)


@dataclass
class TorrentCheck:
    bencode_ok: bool = False
    hash_match: bool = False
    computed_hash: str = ""
    info_hash_v2: str = ""
    is_hybrid: bool = False
    is_disc_dump: bool = False
    root_name: str = ""
    total_files: int = 0
    total_bytes: int = 0
    video_count: int = 0
    main_video_count: int = 0
    total_video_bytes: int = 0
    files: list[dict[str, Any]] = field(default_factory=list)
    reject_reason: str = ""

    @property
    def passed(self) -> bool:
        return (
            self.bencode_ok
            and self.hash_match
            and not self.is_disc_dump
            and self.video_count >= 1
            and self.total_video_bytes >= MIN_VIDEO_BYTES
            and not self.reject_reason
        )


def verify_torrent_bytes(
    data: bytes,
    expected_info_hash: str | None = None,
    *,
    min_video_bytes: int = MIN_VIDEO_BYTES,
) -> TorrentCheck:
    """Cryptographically verify raw `.torrent` bytes against `expected_info_hash` and list video files."""
    res = TorrentCheck()
    try:
        root, info_span = bdecode_with_info_span(data)
    except BencodeError:
        res.reject_reason = "invalid_bencode"
        return res

    info = root.get(b"info")
    if not isinstance(info, dict) or info_span is None:
        res.reject_reason = "missing_info_dict"
        return res

    raw_info = data[info_span[0] : info_span[1]]
    computed_v1 = hashlib.sha1(raw_info).hexdigest().lower()
    res.bencode_ok = True
    res.computed_hash = computed_v1
    res.root_name = _btext(info.get(b"name.utf-8") or info.get(b"name") or "")

    if info.get(b"meta version") == 2:
        res.info_hash_v2 = hashlib.sha256(raw_info).hexdigest().lower()
        res.is_hybrid = b"pieces" in info

    exp = (expected_info_hash or "").strip().lower()
    if exp:
        if computed_v1 == exp:
            res.hash_match = True
        elif res.info_hash_v2 and not res.is_hybrid and res.info_hash_v2[:40] == exp:
            res.computed_hash = res.info_hash_v2[:40]
            res.hash_match = True
        else:
            res.reject_reason = "hash_mismatch"
            return res
    else:
        res.hash_match = True

    raw_files = extract_raw_files(info)
    non_pad = [f for f in raw_files if not f.get("is_padding")]
    res.total_files = len(non_pad)
    res.total_bytes = sum(int(f.get("size") or 0) for f in non_pad)

    if detect_disc_dump(raw_files, res.root_name):
        res.is_disc_dump = True
        res.reject_reason = "disc_dump_bdmv_iso"
        return res

    videos = [
        {
            "index": int(f["index"]),
            "path": str(f["path"]),
            "size": int(f["size"]),
            "extra": _is_extra_video(str(f["path"])),
        }
        for f in non_pad
        if _file_ext(str(f["path"])) in VIDEO_EXTS
    ]
    res.files = videos
    res.video_count = len(videos)
    res.main_video_count = sum(1 for v in videos if not v["extra"])
    res.total_video_bytes = sum(int(v["size"]) for v in videos)

    if res.video_count == 0:
        res.reject_reason = "no_video_files"
    elif res.total_video_bytes < min_video_bytes:
        res.reject_reason = "video_too_small"

    return res
