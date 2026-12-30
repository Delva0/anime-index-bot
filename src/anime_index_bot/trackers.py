"""Async public anime BitTorrent tracker clients (Mikan RSS, DMHY HTML, Nyaa HTML `s=seeders&o=desc`,
Sukebei HTML `s=seeders&o=desc`, AcgnX RSS), proxy-aware `httpx` client factory, and `.torrent` fetcher
(including DMHY topic page -> `dl.dmhy.org/*.torrent` extraction).

Zero external HTML/XML parsers (pure Python stdlib + `httpx`), zero private credentials.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
import xml.etree.ElementTree as ET
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from typing import Any

from urllib.parse import urlparse

import httpx

from .catalog import CatalogItem, is_item_nsfw
from .rules import (
    MIN_RELEVANCE_VERIFIED,
    _BOXSET_MARKER_RE,
    build_magnet,
    build_search_queries,
    build_strict_ref_titles,
    check_candidate_universal_gates,
    cjk_chars,
    clean_query_title,
    clean_ws,
    compute_title_relevance,
    distinguishing_tail_queries,
    extract_franchise_and_subtitles,
    extract_romaji_from_hits,
    format_size,
    latin_tokens,
    normalize_info_hash,
    parse_release_meta,
    parse_size_bytes,
    short_head_query,
)

SEARCH_HEADERS: dict[str, str] = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9,zh-TW;q=0.8,en;q=0.7",
}

_SIZE_RE = re.compile(r"([0-9]+(?:\.[0-9]+)?)\s*(TiB|GiB|MiB|KiB|TB|GB|MB|KB|B)\b", re.I)
_DMHY_TORRENT_RE = re.compile(r'href=["\']((?:https?:)?//dl\.dmhy\.org/[^"\']+\.torrent)["\']', re.I)
_GENERIC_TORRENT_HREF_RE = re.compile(r'href=["\']((?:https?:)?//[^"\']+\.torrent|/[^"\']+\.torrent)["\']', re.I)
MAX_TORRENT_BYTES: int = 4 * 1024 * 1024

_HOST_PACING: dict[str, tuple[int, float]] = {
    "nyaa.si": (1, 1.05),
    "sukebei.nyaa.si": (1, 1.05),
    "share.dmhy.org": (1, 0.95),
    "dl.dmhy.org": (2, 0.40),
    "share.acgnx.se": (1, 0.85),
    "mikanime.tv": (2, 0.30),
    "mikanani.me": (2, 0.30),
}


class TrackerRateLimiter:
    """Per-host concurrency gate, minimum request spacing, and HTTP 429/503 circuit-breaker cooldown."""

    def __init__(self, *, enabled: bool = True) -> None:
        self.enabled = enabled
        self._sems: dict[str, asyncio.Semaphore] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._next_ok: dict[str, float] = {}

    def _host_key(self, url: str) -> str:
        return (urlparse(url).hostname or "default").lower()

    def _cfg(self, host: str) -> tuple[int, float]:
        return _HOST_PACING.get(host, (2, 0.45))

    def _sem(self, host: str) -> asyncio.Semaphore:
        if host not in self._sems:
            conc, _ = self._cfg(host)
            self._sems[host] = asyncio.Semaphore(conc)
        return self._sems[host]

    def _lock(self, host: str) -> asyncio.Lock:
        if host not in self._locks:
            self._locks[host] = asyncio.Lock()
        return self._locks[host]

    def record_backoff(self, url: str, wait_s: float) -> None:
        if not self.enabled:
            return
        host = self._host_key(url)
        until = time.monotonic() + max(1.0, min(30.0, float(wait_s)))
        self._next_ok[host] = max(self._next_ok.get(host, 0.0), until)

    async def acquire_slot(self, url: str) -> asyncio.Semaphore | None:
        if not self.enabled:
            return None
        host = self._host_key(url)
        sem = self._sem(host)
        await sem.acquire()
        try:
            _, min_gap = self._cfg(host)
            async with self._lock(host):
                now = time.monotonic()
                wait = self._next_ok.get(host, 0.0) - now
                if wait > 0:
                    await asyncio.sleep(wait)
                    now = time.monotonic()
                self._next_ok[host] = now + min_gap
            return sem
        except BaseException:
            sem.release()
            raise


def _parse_retry_after(resp: httpx.Response, default_s: float) -> float:
    hdr = (resp.headers.get("Retry-After") or "").strip()
    if hdr.isdigit():
        return max(1.5, min(25.0, float(hdr)))
    return default_s


def resolve_proxy_url(explicit_proxy: str | None = None) -> str:
    """Resolve optional HTTP/HTTPS proxy URL from argument or env; returns `''` for direct mode (GitHub Actions)."""
    raw = (
        explicit_proxy
        or os.environ.get("ANIME_INDEX_PROXY")
        or os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("HTTP_PROXY")
        or os.environ.get("http_proxy")
        or ""
    ).strip()
    if raw.lower().startswith(("http://", "https://")):
        return raw
    return ""


def build_http_clients(proxy_url: str | None = None) -> list[httpx.AsyncClient]:
    """Create proxy-aware `httpx.AsyncClient` list with `max_keepalive_connections=0` so cancelled
    proxy tunnels never poison keepalive pools. Automatically runs direct when no proxy is configured."""
    chosen = resolve_proxy_url(proxy_url)
    base_kw: dict[str, Any] = dict(
        headers=SEARCH_HEADERS,
        follow_redirects=True,
        trust_env=False,
        timeout=httpx.Timeout(14.0, connect=6.0),
        limits=httpx.Limits(max_connections=None, max_keepalive_connections=0),
    )
    clients: list[httpx.AsyncClient] = []
    if chosen:
        clients.append(httpx.AsyncClient(proxy=chosen, **base_kw))
    clients.append(httpx.AsyncClient(**base_kw))
    return clients


def parse_date_short(raw: str | None) -> str:
    if not raw:
        return ""
    s = raw.strip()
    m = re.search(r"(\d{4})[-/](\d{2})[-/](\d{2})", s)
    if m:
        return f"{m.group(1)}-{m.group(2)}-{m.group(3)}"
    try:
        dt = parsedate_to_datetime(s)
        if dt is not None:
            return dt.strftime("%Y-%m-%d")
    except Exception:
        pass
    return ""


def extract_dmhy_torrent_url(html_text: str) -> str | None:
    """Extract direct `https://dl.dmhy.org/...torrent` link from a DMHY topic HTML page."""
    m = _DMHY_TORRENT_RE.search(html_text or "")
    if not m:
        return None
    url = m.group(1).strip()
    return f"https:{url}" if url.startswith("//") else url


# ---------------------------------------------------------------------------
# Pure-Stdlib HTML & RSS Parsers
# ---------------------------------------------------------------------------

class _DmhyTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.in_table = False
        self.in_tbody = False
        self.in_tr = False
        self.in_td = False
        self.td_idx = -1
        self.cur_row: dict[str, Any] = {}
        self.cur_href = ""
        self.cur_a_text: list[str] = []
        self.in_a = False
        self.td_text: list[str] = []
        self.rows: list[dict[str, Any]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        amap = dict(attrs)
        if tag == "table" and amap.get("id") == "topic_list":
            self.in_table = True
            return
        if not self.in_table:
            return
        if tag == "tbody":
            self.in_tbody = True
        elif tag == "tr" and self.in_tbody:
            self.in_tr = True
            self.td_idx = -1
            self.cur_row = {"tds": [], "links": []}
        elif tag == "td" and self.in_tr:
            self.in_td = True
            self.td_idx += 1
            self.td_text = []
        elif tag == "a" and self.in_td:
            self.in_a = True
            self.cur_href = amap.get("href") or ""
            self.cur_a_text = []

    def handle_endtag(self, tag: str) -> None:
        if not self.in_table:
            return
        if tag == "table":
            self.in_table = False
            self.in_tbody = False
            self.in_tr = False
            self.in_td = False
        elif tag == "tbody":
            self.in_tbody = False
        elif tag == "tr" and self.in_tr:
            self.in_tr = False
            if len(self.cur_row.get("tds", [])) >= 8:
                self.rows.append(self.cur_row)
        elif tag == "td" and self.in_td:
            self.in_td = False
            self.cur_row["tds"].append(clean_ws("".join(self.td_text)))
        elif tag == "a" and self.in_a:
            self.in_a = False
            self.cur_row["links"].append((self.td_idx, self.cur_href, clean_ws("".join(self.cur_a_text))))

    def handle_data(self, data: str) -> None:
        if self.in_td:
            self.td_text.append(data)
            if self.in_a:
                self.cur_a_text.append(data)


def parse_dmhy_html(html_text: str, limit: int = 50) -> list[dict[str, Any]]:
    parser = _DmhyTableParser()
    parser.feed(html_text)
    out: list[dict[str, Any]] = []
    for row in parser.rows:
        tds = row["tds"]
        links = row["links"]
        title = ""
        team = ""
        page_url = ""
        magnet = ""
        for idx, href, text in links:
            if idx == 2:
                if "/team_id/" in href and not team:
                    team = text
                elif "/topics/view/" in href and not title:
                    title = text
                    page_url = f"https://share.dmhy.org{href}" if href.startswith("/") else href
            elif idx == 3 and href.startswith("magnet:") and not magnet:
                magnet = href
        ih = normalize_info_hash(magnet)
        if not title or not ih:
            continue

        def _int(s: str) -> int:
            s2 = s.replace(",", "").strip()
            return int(s2) if s2.isdigit() else 0

        size_str = tds[4] if len(tds) > 4 else ""
        out.append(
            {
                "source": "DMHY",
                "title": title,
                "team": team,
                "category": tds[1] if len(tds) > 1 else "",
                "published": parse_date_short(tds[0] if tds else ""),
                "size": size_str,
                "size_bytes": parse_size_bytes(size_str),
                "seeders": _int(tds[5]) if len(tds) > 5 else 0,
                "leechers": _int(tds[6]) if len(tds) > 6 else 0,
                "downloads": _int(tds[7]) if len(tds) > 7 else 0,
                "info_hash": ih,
                "magnet": build_magnet(ih, title, magnet),
                "torrent_url": None,
                "page_url": page_url,
                "trusted": False,
            }
        )
        if len(out) >= limit:
            break
    return out


class _NyaaTableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.in_tbody = False
        self.in_tr = False
        self.in_td = False
        self.td_idx = -1
        self.tr_cls = ""
        self.cur_row: dict[str, Any] = {}
        self.td_text: list[str] = []
        self.in_a = False
        self.cur_a_attrs: dict[str, str] = {}
        self.cur_a_text: list[str] = []
        self.rows: list[dict[str, Any]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        amap = {k: (v or "") for k, v in attrs}
        if tag == "tbody":
            self.in_tbody = True
        elif tag == "tr" and self.in_tbody:
            self.in_tr = True
            self.tr_cls = amap.get("class", "")
            self.td_idx = -1
            self.cur_row = {"cls": self.tr_cls, "tds": [], "links": []}
        elif tag == "td" and self.in_tr:
            self.in_td = True
            self.td_idx += 1
            self.td_text = []
        elif tag == "a" and self.in_td:
            self.in_a = True
            self.cur_a_attrs = amap
            self.cur_a_text = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "tbody":
            self.in_tbody = False
        elif tag == "tr" and self.in_tr:
            self.in_tr = False
            if len(self.cur_row.get("tds", [])) >= 7:
                self.rows.append(self.cur_row)
        elif tag == "td" and self.in_td:
            self.in_td = False
            self.cur_row["tds"].append(clean_ws("".join(self.td_text)))
        elif tag == "a" and self.in_a:
            self.in_a = False
            self.cur_row["links"].append(
                (self.td_idx, self.cur_a_attrs.get("href", ""), self.cur_a_attrs.get("title", ""), clean_ws("".join(self.cur_a_text)))
            )

    def handle_data(self, data: str) -> None:
        if self.in_td:
            self.td_text.append(data)
            if self.in_a:
                self.cur_a_text.append(data)


def parse_nyaa_html(html_text: str, site_label: str, base_url: str, limit: int = 40) -> list[dict[str, Any]]:
    parser = _NyaaTableParser()
    parser.feed(html_text)
    out: list[dict[str, Any]] = []
    base = base_url.rstrip("/")
    for row in parser.rows:
        tds = row["tds"]
        links = row["links"]
        category = ""
        title = ""
        page_url = ""
        torrent_url = ""
        magnet = ""
        for idx, href, attr_title, text in links:
            if idx == 0 and attr_title and not category:
                category = attr_title
            elif idx == 1:
                if "#comments" in href or "/comments" in href:
                    continue
                if "/view/" in href and not title:
                    title = clean_ws(attr_title or text)
                    page_url = f"{base}{href}" if href.startswith("/") else href
            elif idx == 2:
                if href.endswith(".torrent") and not torrent_url:
                    torrent_url = f"{base}{href}" if href.startswith("/") else href
                elif href.startswith("magnet:") and not magnet:
                    magnet = href
        ih = normalize_info_hash(magnet)
        if not title or not ih:
            continue

        def _ni(s: str) -> int:
            s2 = s.replace(",", "").strip()
            return int(s2) if s2.isdigit() else 0

        size_str = tds[3] if len(tds) > 3 else ""
        out.append(
            {
                "source": site_label,
                "title": title,
                "team": "",
                "category": category,
                "published": parse_date_short(tds[4] if len(tds) > 4 else ""),
                "size": size_str,
                "size_bytes": parse_size_bytes(size_str),
                "seeders": _ni(tds[5]) if len(tds) > 5 else 0,
                "leechers": _ni(tds[6]) if len(tds) > 6 else 0,
                "downloads": _ni(tds[7]) if len(tds) > 7 else 0,
                "info_hash": ih,
                "magnet": build_magnet(ih, title, magnet),
                "torrent_url": torrent_url or None,
                "page_url": page_url,
                "trusted": "success" in row.get("cls", ""),
            }
        )
        if len(out) >= limit:
            break
    return out


def parse_mikan_rss(xml_text: str, limit: int = 35) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return out
    ns = {"m": "https://mikanani.me/0.1/"}
    for item in root.findall("./channel/item"):
        title = clean_ws(item.findtext("title"))
        link = clean_ws(item.findtext("link"))
        enc = item.find("enclosure")
        turl = enc.attrib.get("url", "") if enc is not None else ""
        ih = normalize_info_hash(link) or normalize_info_hash(turl)
        if not title or not ih:
            continue
        length_str = (
            (enc.attrib.get("length") if enc is not None else "")
            or item.findtext("m:torrent/m:contentLength", namespaces=ns)
            or ""
        )
        size_bytes = int(length_str) if length_str.isdigit() else parse_size_bytes(item.findtext("description"))
        pub = item.findtext("m:torrent/m:pubDate", namespaces=ns) or item.findtext("pubDate")
        out.append(
            {
                "source": "Mikan",
                "title": title,
                "team": "",
                "category": "動畫",
                "published": parse_date_short(pub),
                "size": format_size(size_bytes),
                "size_bytes": size_bytes,
                "seeders": 0,
                "leechers": 0,
                "downloads": 0,
                "info_hash": ih,
                "magnet": build_magnet(ih, title),
                "torrent_url": turl or None,
                "page_url": link,
                "trusted": True,
            }
        )
        if len(out) >= limit:
            break
    return out


def parse_acgnx_rss(xml_text: str, limit: int = 35) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return out
    for item in root.findall("./channel/item"):
        title = clean_ws(item.findtext("title"))
        enc = item.find("enclosure")
        mag = enc.attrib.get("url", "") if enc is not None else ""
        desc = item.findtext("description") or ""
        ih = normalize_info_hash(mag) or normalize_info_hash(desc)
        if not title or not ih:
            continue
        size_m = _SIZE_RE.search(desc)
        size_str = f"{size_m.group(1)} {size_m.group(2)}" if size_m else ""
        cat_txt = clean_ws(item.findtext("category"))
        out.append(
            {
                "source": "AcgnX",
                "title": title,
                "team": "",
                "category": cat_txt,
                "published": parse_date_short(item.findtext("pubDate")),
                "size": size_str,
                "size_bytes": parse_size_bytes(size_str),
                "seeders": 0,
                "leechers": 0,
                "downloads": 0,
                "info_hash": ih,
                "magnet": build_magnet(ih, title, mag),
                "torrent_url": None,
                "page_url": clean_ws(item.findtext("link")),
                "trusted": False,
            }
        )
        if len(out) >= limit:
            break
    return out


# ---------------------------------------------------------------------------
# Async `.torrent` Fetcher (Nyaa / Sukebei / Mikan / DMHY topic page)
# ---------------------------------------------------------------------------

async def fetch_torrent_bytes(
    clients: list[httpx.AsyncClient],
    *,
    torrent_url: str | None = None,
    page_url: str | None = None,
    timeout_s: float = 10.0,
    rate_limiter: TrackerRateLimiter | None = None,
) -> tuple[bytes | None, str | None, str]:
    """Download raw `.torrent` bytes for cryptographic verification.

    Returns `(raw_bytes, resolved_torrent_url, error_reason)`.
    Supports DMHY & AcgnX topic pages by extracting direct `.torrent` links.
    """
    primary_cli = clients[0]
    turl = (torrent_url or "").strip()
    purl = (page_url or "").strip()

    async def _paced_get(cli: httpx.AsyncClient, u: str, *, t_read: float) -> httpx.Response:
        sem = await rate_limiter.acquire_slot(u) if rate_limiter else None
        try:
            return await cli.get(u, headers=SEARCH_HEADERS, timeout=httpx.Timeout(t_read, connect=5.0))
        finally:
            if sem is not None:
                sem.release()

    if not turl and purl and ("share.dmhy.org/topics/view/" in purl or "share.acgnx.se/show-" in purl):
        try:
            rp = await _paced_get(primary_cli, purl, t_read=timeout_s)
            if rp.status_code == 200 and rp.text:
                extracted = extract_dmhy_torrent_url(rp.text)
                if not extracted and "share.acgnx.se/" in purl:
                    mg = _GENERIC_TORRENT_HREF_RE.search(rp.text)
                    if mg:
                        href = mg.group(1).strip()
                        if href.startswith("//"):
                            extracted = f"https:{href}"
                        elif href.startswith("/"):
                            extracted = f"https://share.acgnx.se{href}"
                        else:
                            extracted = href
                if extracted:
                    turl = extracted
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            return None, None, f"topic_page_error:{type(exc).__name__}"

    if not turl:
        return None, None, "no_torrent_url"

    is_mikan = "mikanani.me/" in turl or "mikanime.tv/" in turl
    urls = [turl]
    if "://mikanani.me/" in turl:
        urls = [turl.replace("://mikanani.me/", "://mikanime.tv/"), turl]
    elif "://mikanime.tv/" in turl:
        urls = [turl, turl.replace("://mikanime.tv/", "://mikanani.me/")]

    # For Mikan when both proxy & direct clients exist, try direct first (`mikanime.tv`) then proxy
    dl_clients = list(reversed(clients)) if (is_mikan and len(clients) > 1) else [primary_cli]
    last_err = "download_failed"
    for u in urls:
        for cli in dl_clients:
            for attempt in range(2):
                try:
                    r = await _paced_get(cli, u, t_read=timeout_s)
                    if r.status_code == 200:
                        content = r.content
                        if len(content) > MAX_TORRENT_BYTES:
                            last_err = "torrent_too_large"
                            break
                        if content.startswith(b"d"):
                            return content, u, ""
                        last_err = "non_bencode_response"
                        break
                    if r.status_code in (429, 503):
                        wait_s = _parse_retry_after(r, 3.0 * (attempt + 1))
                        if rate_limiter:
                            rate_limiter.record_backoff(u, wait_s)
                        last_err = f"http_{r.status_code}"
                        if attempt == 0:
                            await asyncio.sleep(min(wait_s, 6.0))
                            continue
                        break
                    if r.status_code in (400, 404, 410):
                        last_err = f"http_{r.status_code}"
                        break
                    last_err = f"http_{r.status_code}"
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    last_err = f"fetch_error:{type(exc).__name__}"
                if attempt == 0:
                    await asyncio.sleep(0.25)
    return None, turl, last_err


# ---------------------------------------------------------------------------
# Multi-Stage Tracker Search Aggregator with Strict General Gates
# ---------------------------------------------------------------------------

async def search_anime_trackers(
    *,
    clients: list[httpx.AsyncClient],
    item: CatalogItem,
    blacklisted_hashes: set[str] | None = None,
    limit: int = 80,
    target_pool_size: int = 10,
    sibling_tv_after: str = "",
    rate_limiter: TrackerRateLimiter | None = None,
    only_trackers: set[str] | None = None,
) -> dict[str, Any]:
    """Run Stage-1 & Stage-2 public tracker search for one `CatalogItem` and return neutral,
    universal-bad-filtered candidates along with exact query, rejection, and tracker-error telemetry."""
    t0 = time.perf_counter()
    queries = build_search_queries(title=item.title, orig=item.orig, aliases=item.aliases)
    use_sukebei = is_item_nsfw(item)
    primary_cli = clients[0]
    banned = {h.lower() for h in (blacklisted_hashes or set())}

    # Authentic references ONLY (never truncated space-split heads!)
    strict_refs = build_strict_ref_titles(
        title=item.title,
        orig=item.orig,
        aliases=item.aliases,
        platform=item.platform,
    )
    franchise_heads, sub_tokens = extract_franchise_and_subtitles(
        title=item.title,
        orig=item.orig,
        aliases=item.aliases,
    )

    executed_queries: list[str] = []

    async def _fetch_one(
        cli: httpx.AsyncClient,
        url: str,
        params: dict[str, Any],
        timeout_s: float = 12.0,
        retries: int = 2,
    ) -> tuple[str | None, str | None]:
        last_err: str | None = None
        for attempt in range(retries + 1):
            backoff_s = 0.0
            sem = await rate_limiter.acquire_slot(url) if rate_limiter else None
            try:
                r = await cli.get(
                    url,
                    params=params,
                    headers=SEARCH_HEADERS,
                    timeout=httpx.Timeout(timeout_s, connect=5.5),
                )
                if r.status_code == 200 and r.text:
                    return r.text, None
                if r.status_code in (400, 404):
                    return None, f"http_{r.status_code}"
                if r.status_code in (429, 503):
                    wait_s = _parse_retry_after(r, 3.5 * (attempt + 1))
                    if rate_limiter:
                        rate_limiter.record_backoff(url, wait_s)
                    last_err = f"http_{r.status_code}"
                    if attempt < retries:
                        backoff_s = min(wait_s, 8.0)
                    else:
                        return None, last_err
                else:
                    last_err = f"http_{r.status_code}"
            except asyncio.CancelledError:
                raise
            except httpx.TimeoutException:
                last_err = "timeout"
            except Exception as exc:
                last_err = f"net_err:{type(exc).__name__}"
            finally:
                if sem is not None:
                    sem.release()
            if attempt < retries:
                await asyncio.sleep(backoff_s if backoff_s > 0 else (0.45 * (attempt + 1)))
        return None, last_err or "unknown_error"

    async def _q_mikan(q_str: str) -> tuple[str, list[dict[str, Any]], str | None]:
        if not q_str:
            return ("Mikan", [], None)
        executed_queries.append(f"Mikan:{q_str}")
        # Prefer direct client on `mikanime.tv` when available, then proxy fallback (no cancelled TLS sockets!)
        attempts: list[tuple[httpx.AsyncClient, str]] = []
        if len(clients) > 1:
            attempts.append((clients[1], "https://mikanime.tv/RSS/Search"))
        attempts.append((primary_cli, "https://mikanime.tv/RSS/Search"))
        attempts.append((primary_cli, "https://mikanani.me/RSS/Search"))
        last_err: str | None = None
        for cli, url in attempts:
            txt, err = await _fetch_one(cli, url, {"searchstr": q_str}, timeout_s=9.5, retries=0)
            if txt:
                return ("Mikan", parse_mikan_rss(txt, limit=35), None)
            last_err = err
        return ("Mikan", [], last_err or "timeout")

    async def _q_dmhy(q_str: str) -> tuple[str, list[dict[str, Any]], str | None]:
        if not q_str:
            return ("DMHY", [], None)
        executed_queries.append(f"DMHY:{q_str}")
        txt, err = await _fetch_one(primary_cli, "https://share.dmhy.org/topics/list", {"keyword": q_str}, timeout_s=12.0, retries=1)
        if not txt:
            return ("DMHY", [], err or "timeout")
        return ("DMHY", parse_dmhy_html(txt, limit=50), None)

    async def _q_acgnx(q_str: str) -> tuple[str, list[dict[str, Any]], str | None]:
        if not q_str:
            return ("AcgnX", [], None)
        executed_queries.append(f"AcgnX:{q_str}")
        txt, err = await _fetch_one(primary_cli, "https://share.acgnx.se/rss.xml", {"keyword": q_str}, timeout_s=10.0, retries=1)
        if not txt:
            return ("AcgnX", [], err or "timeout")
        return ("AcgnX", parse_acgnx_rss(txt, limit=35), None)

    async def _q_nyaa(q_str: str) -> tuple[str, list[dict[str, Any]], str | None]:
        if not q_str:
            return ("Nyaa", [], None)
        executed_queries.append(f"Nyaa:{q_str}")
        txt, err = await _fetch_one(
            primary_cli,
            "https://nyaa.si/",
            {"f": "0", "c": "1_0", "q": q_str, "s": "seeders", "o": "desc"},
            timeout_s=12.0,
            retries=1,
        )
        if not txt:
            return ("Nyaa", [], err or "timeout")
        return ("Nyaa", parse_nyaa_html(txt, "Nyaa", "https://nyaa.si", limit=40), None)

    async def _q_sukebei(q_str: str, cat: str = "1_1") -> tuple[str, list[dict[str, Any]], str | None]:
        if not q_str:
            return ("Sukebei", [], None)
        executed_queries.append(f"Sukebei({cat}):{q_str}")
        txt, err = await _fetch_one(
            primary_cli,
            "https://sukebei.nyaa.si/",
            {"f": "0", "c": cat, "q": q_str, "s": "seeders", "o": "desc"},
            timeout_s=12.0,
            retries=1,
        )
        if not txt:
            return ("Sukebei", [], err or "timeout")
        return ("Sukebei", parse_nyaa_html(txt, "Sukebei", "https://sukebei.nyaa.si", limit=35), None)

    merged: dict[str, dict[str, Any]] = {}
    source_stats: dict[str, int] = {}
    reject_counts: dict[str, int] = {}
    tracker_errors: dict[str, str] = {}
    tracker_ok: set[str] = set()

    def _bump_rej(reason: str) -> None:
        reject_counts[reason] = reject_counts.get(reason, 0) + 1

    def _ingest(results: list[Any], extra_strict_refs: list[str] | None = None) -> int:
        added = 0
        active_refs = strict_refs if not extra_strict_refs else [*strict_refs, *extra_strict_refs]
        for res in results:
            if isinstance(res, Exception) or not isinstance(res, tuple):
                continue
            sname, items_raw, err = res
            if err:
                if sname not in tracker_ok:
                    tracker_errors[sname] = err
            else:
                tracker_ok.add(sname)
                tracker_errors.pop(sname, None)
            source_stats[sname] = source_stats.get(sname, 0) + len(items_raw)
            for it in items_raw:
                ih = str(it["info_hash"]).lower()
                if ih in banned:
                    _bump_rej("blacklisted")
                    continue
                gate_fails = check_candidate_universal_gates(
                    cand_title=it["title"],
                    category=it.get("category"),
                    size_bytes=int(it.get("size_bytes") or 0),
                    cand_published=str(it.get("published") or ""),
                    anime_date=item.date,
                    anime_year=item.year,
                    platform=item.platform,
                    item_title=item.title,
                    item_orig=item.orig,
                    item_aliases=item.aliases,
                    sibling_tv_after=sibling_tv_after,
                    is_nsfw=use_sukebei,
                    first_only=True,
                )
                if gate_fails:
                    _bump_rej(gate_fails[0][0])
                    continue

                meta = parse_release_meta(
                    it["title"], it.get("team"), it.get("category"), it.get("size_bytes", 0), item_title=item.title
                )
                rel = compute_title_relevance(it["title"], active_refs, is_nsfw=use_sukebei, platform=item.platform)
                needs_file_proof = False
                if rel < MIN_RELEVANCE_VERIFIED:
                    # Provisional boxset file-proof queue: ONLY packs/boxsets matching franchise head
                    # are allowed through to `.torrent` download, where decoded filenames MUST prove
                    # this entry's distinguishing subtitle! Single-work releases are rejected immediately.
                    if franchise_heads and sub_tokens and (meta.get("is_pack") or _BOXSET_MARKER_RE.search(it["title"])):
                        head_rel = compute_title_relevance(it["title"], franchise_heads, is_nsfw=use_sukebei, platform=item.platform)
                        if head_rel >= 0.72:
                            rel = head_rel
                            needs_file_proof = True
                        else:
                            _bump_rej("low_relevance")
                            continue
                    else:
                        _bump_rej("low_relevance")
                        continue

                if ih not in merged:
                    merged[ih] = {
                        **it,
                        **meta,
                        "relevance": rel,
                        "needs_file_proof": needs_file_proof,
                        "trackers": [sname],
                    }
                    added += 1
                else:
                    cur = merged[ih]
                    if sname not in cur["trackers"]:
                        cur["trackers"].append(sname)
                    cur["seeders"] = max(int(cur.get("seeders") or 0), int(it.get("seeders") or 0))
                    cur["leechers"] = max(int(cur.get("leechers") or 0), int(it.get("leechers") or 0))
                    cur["downloads"] = max(int(cur.get("downloads") or 0), int(it.get("downloads") or 0))
                    if not needs_file_proof and cur.get("needs_file_proof"):
                        cur["needs_file_proof"] = False
                        cur["relevance"] = rel
                    else:
                        cur["relevance"] = max(float(cur.get("relevance") or 0.0), rel)
                    if not cur.get("torrent_url") and it.get("torrent_url"):
                        cur["torrent_url"] = it["torrent_url"]
                    if not cur.get("page_url") and it.get("page_url"):
                        cur["page_url"] = it["page_url"]
                    if not cur.get("published") and it.get("published"):
                        cur["published"] = it["published"]
                    if not cur.get("size_bytes") and it.get("size_bytes"):
                        cur["size_bytes"] = it["size_bytes"]
                        cur["size"] = it["size"] or format_size(it["size_bytes"])
                    if not cur.get("group") and it.get("team"):
                        cur["group"] = it["team"]
                    if it.get("trusted"):
                        cur["trusted"] = True
                    if "&tr=" in (it.get("magnet") or "") and "&tr=" not in (cur.get("magnet") or ""):
                        cur["magnet"] = it["magnet"]
        return added

    async def _run_stage(
        coros: list[Any],
        *,
        soft_grace_s: float = 2.5,
        hard_cap_s: float = 16.0,
        allow_early_stop: bool = False,
        extra_strict_refs: list[str] | None = None,
    ) -> None:
        pending = {asyncio.create_task(c) for c in coros}
        deadline = time.monotonic() + hard_cap_s
        grace_deadline: float | None = None
        try:
            while pending:
                now = time.monotonic()
                cap = min(deadline, grace_deadline) if grace_deadline is not None else deadline
                rem = cap - now
                if rem <= 0:
                    break
                done, pending = await asyncio.wait(pending, timeout=rem, return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    break
                batch_res = []
                for t in done:
                    try:
                        batch_res.append(t.result())
                    except Exception:
                        pass
                _ingest(batch_res, extra_strict_refs=extra_strict_refs)
                if allow_early_stop and grace_deadline is None and pending:
                    strict_only = [c for c in merged.values() if not c.get("needs_file_proof")]
                    seeded_only = [c for c in strict_only if int(c.get("seeders") or 0) > 0]
                    if len(strict_only) >= max(12, target_pool_size + 4) and len(seeded_only) >= 3 and len(pending) <= 1:
                        grace_deadline = time.monotonic() + soft_grace_s
        finally:
            for t in pending:
                t.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)

    allowed_tr = {t.strip().lower() for t in only_trackers if t.strip()} if only_trackers else None

    def _tr_on(name: str) -> bool:
        return allowed_tr is None or name.lower() in allowed_tr

    # Stage 1: Primary concurrent query (NEVER cancel Nyaa/Sukebei early when Mikan/DMHY finish first!)
    stage1_tasks: list[Any] = []
    if _tr_on("mikan"):
        stage1_tasks.append(_q_mikan(queries["zh"]))
    if _tr_on("nyaa"):
        stage1_tasks.append(_q_nyaa(queries["global"]))
    if _tr_on("dmhy"):
        stage1_tasks.append(_q_dmhy(queries["zh"]))
    if use_sukebei and _tr_on("sukebei"):
        # Preserve `THE ANIMATION` in Stage-1 Sukebei query BEFORE over-stripping to generic 1-word core!
        orig_full = clean_query_title(item.orig)
        suke_q1 = orig_full or queries["global"] or queries["zh_core"]
        stage1_tasks.append(_q_sukebei(suke_q1, cat="1_1"))
        if queries["global"] and queries["global"].lower() != suke_q1.lower():
            stage1_tasks.append(_q_sukebei(queries["global"], cat="1_1"))
    if _tr_on("nyaa") and item.year and len(latin_tokens(queries["global"])) == 1 and not cjk_chars(queries["global"]):
        stage1_tasks.append(_q_nyaa(f"{queries['global']} {item.year}"))
    if stage1_tasks:
        await _run_stage(stage1_tasks, hard_cap_s=18.0, allow_early_stop=False)

    # Stage 2: Expand pool until ample (`target_pool_size`, default 10) distinct candidates are collected
    strict_hits = [c for c in merged.values() if not c.get("needs_file_proof")]
    seeded_hits = [c for c in strict_hits if int(c.get("seeders") or 0) > 0]
    if len(strict_hits) < target_pool_size or len(seeded_hits) < 3:
        stage2_tasks: list[Any] = []
        tried_nyaa = {queries["global"].lower()}
        tried_suke = {(clean_query_title(item.orig) or queries["global"] or queries["zh_core"]).lower(), queries["global"].lower()}
        extra_strict_refs: list[str] = []

        # Recency-overflow Season-1 fallback (e.g. Season 2 flooded page 1 of Mikan/DMHY -> 70 season_violation!)
        if reject_counts.get("season_violation", 0) >= 4 and len(strict_hits) == 0:
            if queries["zh_core"]:
                if _tr_on("dmhy"):
                    stage2_tasks.append(_q_dmhy(f"{queries['zh_core']} 合集"))
                if _tr_on("mikan"):
                    stage2_tasks.append(_q_mikan(f"{queries['zh_core']} 01"))
            if _tr_on("nyaa") and queries["global_core"]:
                q_s1 = f"{queries['global_core']} S01"
                tried_nyaa.add(q_s1.lower())
                stage2_tasks.append(_q_nyaa(q_s1))

        if queries["zh_core"] and queries["zh_core"] != queries["zh"]:
            if _tr_on("mikan"):
                stage2_tasks.append(_q_mikan(queries["zh_core"]))
            if _tr_on("dmhy"):
                stage2_tasks.append(_q_dmhy(queries["zh_core"]))

        # Franchise heads are used for RETRIEVAL / BOXSET RECALL ONLY — NEVER added to `extra_strict_refs`!
        zh_short = short_head_query(queries["zh_core"])
        if zh_short and zh_short not in (queries["zh"], queries["zh_core"]) and len(strict_hits) < 4:
            if _tr_on("dmhy"):
                stage2_tasks.append(_q_dmhy(zh_short))
            if _tr_on("mikan"):
                stage2_tasks.append(_q_mikan(zh_short))

        if _tr_on("acgnx") and len(strict_hits) < 6 and queries["zh"]:
            stage2_tasks.append(_q_acgnx(queries["zh_core"] or queries["zh"]))

        orig_short = short_head_query(queries["orig_core"])
        global_short = short_head_query(queries["global_core"])
        if _tr_on("nyaa"):
            for q_cand in (queries["global_core"], queries["orig_core"], global_short, orig_short):
                if q_cand and q_cand.lower() not in tried_nyaa:
                    tried_nyaa.add(q_cand.lower())
                    stage2_tasks.append(_q_nyaa(q_cand))

        # Subtitle-tail fallback ONLY when Stage 1 yielded 0 hits (solves anthology / underscore-glued titles;
        # retrieval ONLY — every returned release must still pass full `strict_refs` + universal gates!)
        if len(strict_hits) == 0:
            zh_tail, gl_tail = distinguishing_tail_queries(title=item.title, orig=item.orig, aliases=item.aliases)
            if _tr_on("dmhy") and zh_tail and zh_tail not in (queries["zh"], queries["zh_core"]):
                stage2_tasks.append(_q_dmhy(zh_tail))
            if _tr_on("nyaa") and gl_tail and gl_tail.lower() not in tried_nyaa:
                tried_nyaa.add(gl_tail.lower())
                stage2_tasks.append(_q_nyaa(gl_tail))

        # Note: `auto_romaji` is intentionally disabled from `extra_strict_refs` (18k backfill proved
        # extracted Latin phrases like `high quality`/`re-encoded`/`sazae-san` poison unrelated shows).
        auto_romaji = ""

        if use_sukebei and _tr_on("sukebei"):
            for sq in (queries["orig_core"], queries["global_core"], orig_short, global_short, queries["zh_core"], auto_romaji):
                if sq and sq.lower() not in tried_suke:
                    tried_suke.add(sq.lower())
                    stage2_tasks.append(_q_sukebei(sq, cat="1_1"))
            if len(seeded_hits) == 0:
                sq_broad = queries["orig_core"] or queries["global_core"] or orig_short
                if sq_broad:
                    stage2_tasks.append(_q_sukebei(sq_broad, cat="0_0"))

        if stage2_tasks:
            await _run_stage(stage2_tasks[:8], soft_grace_s=2.5, hard_cap_s=16.0, allow_early_stop=True, extra_strict_refs=extra_strict_refs)

    # Neutral deterministic ordering: direct matches before provisional boxsets, packs before singles,
    # then seeders, relevance, published date, info_hash (NO device/codec/subtitle scoring bias in 全表!)
    ordered = list(merged.values())
    ordered.sort(
        key=lambda x: (
            0 if x.get("needs_file_proof") else 1,
            1 if x.get("is_pack") else 0,
            int(x.get("seeders") or 0),
            float(x.get("relevance") or 0.0),
            str(x.get("published") or ""),
            str(x.get("info_hash") or ""),
        ),
        reverse=True,
    )

    return {
        "queries": queries,
        "executed_queries": executed_queries,
        "source_stats": source_stats,
        "reject_counts": reject_counts,
        "tracker_errors": tracker_errors,
        "elapsed_ms": round((time.perf_counter() - t0) * 1000),
        "candidates": ordered[:limit],
    }
