"""Self-healing unattended runner for `old-win10` (domestic residential IP + local proxy).

Production-grade closed-loop automation:
  1. Bilibili direct domestic-IP sync (`trust_env=False`) with persistent per-UP `created`
     watermarks & adaptive outage catch-up (`state.json` -> auto-paginates up to 6 pages/UP
     and scales PGC pages after power-offs, 412 cooldowns, or expired cookies).
  2. Sukebei NSFW incremental sync over local proxy (`http://127.0.0.1:10808`, 2-year rolling
     window with automatic proxy health gate so broken routes never block Bilibili).
  3. Conflict-free monotonic replay & `git push` over an embedded local ephemeral TCP ->
     HTTP CONNECT tunnel to `ssh.github.com:443` (MinGit OpenSSH + write-scoped Deploy Key).
  4. Full observability: publishes zero-secret telemetry to `manifest/health/oldpc_status.json`
     (on any manifest update, status transition, or >= 20h heartbeat) + local `HEALTH.txt`,
     paired with GitHub Actions `health-check.yml` for automatic Issue alerts & auto-close.
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import httpx

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")


def _utc_iso(ts: float | int | None = None) -> str:
    dt = _dt.datetime.fromtimestamp(float(ts), tz=_dt.timezone.utc) if ts is not None else _dt.datetime.now(_dt.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_utc_iso(s: str | None) -> float | None:
    if not s:
        return None
    try:
        return _dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")).timestamp()
    except Exception:
        return None


def _load_json_safe(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _save_json_atomic(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _start_http_connect_tunnel(
    proxy_host: str,
    proxy_port: int,
    target_host: str,
    target_port: int,
) -> tuple[socket.socket, int]:
    """Start a local ephemeral TCP listener forwarding each connection via HTTP CONNECT."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(8)
    port = int(srv.getsockname()[1])

    def _pipe(src: socket.socket, dst: socket.socket) -> None:
        try:
            while True:
                data = src.recv(32768)
                if not data:
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    def _handle(cli: socket.socket) -> None:
        up: socket.socket | None = None
        try:
            up = socket.create_connection((proxy_host, proxy_port), timeout=15.0)
            up.settimeout(None)
            req = (
                f"CONNECT {target_host}:{target_port} HTTP/1.1\r\n"
                f"Host: {target_host}:{target_port}\r\n"
                f"Proxy-Connection: Keep-Alive\r\n\r\n"
            ).encode("ascii")
            up.sendall(req)
            buf = b""
            while b"\r\n\r\n" not in buf:
                chunk = up.recv(4096)
                if not chunk:
                    raise RuntimeError("Proxy closed during HTTP CONNECT")
                buf += chunk
                if len(buf) > 16384:
                    raise RuntimeError("Proxy CONNECT header too large")
            hdr, rest = buf.split(b"\r\n\r\n", 1)
            status = hdr.split(b"\r\n", 1)[0].decode("latin1", errors="replace")
            if " 200 " not in status:
                raise RuntimeError(f"Proxy CONNECT rejected: {status}")
            if rest:
                cli.sendall(rest)
            t1 = threading.Thread(target=_pipe, args=(cli, up), daemon=True)
            t2 = threading.Thread(target=_pipe, args=(up, cli), daemon=True)
            t1.start()
            t2.start()
            t1.join()
            t2.join()
        except Exception:
            pass
        finally:
            for s in (cli, up):
                if s is not None:
                    try:
                        s.close()
                    except OSError:
                        pass

    def _accept() -> None:
        while True:
            try:
                cli, _ = srv.accept()
            except OSError:
                break
            threading.Thread(target=_handle, args=(cli,), daemon=True).start()

    threading.Thread(target=_accept, daemon=True).start()
    return srv, port


def _build_git_env(
    *,
    deploy_key: Path | None,
    ssh_exe: str,
    proxy_host: str,
    proxy_port: int,
) -> dict[str, str]:
    env = os.environ.copy()
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["HTTP_PROXY"] = f"http://{proxy_host}:{proxy_port}"
    env["HTTPS_PROXY"] = f"http://{proxy_host}:{proxy_port}"
    if deploy_key and deploy_key.is_file():
        ssh_bin = ssh_exe if Path(ssh_exe).is_file() else "ssh"
        ssh_posix = ssh_bin.replace("\\", "/")
        key_posix = str(deploy_key).replace("\\", "/")
        env["GIT_SSH_COMMAND"] = (
            f'"{ssh_posix}" -i "{key_posix}" -o IdentitiesOnly=yes '
            f"-o StrictHostKeyChecking=accept-new -o BatchMode=yes "
            f"-o HostKeyAlias=[ssh.github.com]:443"
        )
    return env


def _safe_stdout(text: str) -> None:
    try:
        sys.stdout.write(text)
        sys.stdout.flush()
    except OSError:
        pass


def _run_cmd(
    cmd: list[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_fh: Any,
    timeout: int = 1800,
) -> int:
    ts = _dt.datetime.now().strftime("%H:%M:%S")
    header = f"[{ts}] $ {' '.join(cmd)}\n"
    _safe_stdout(header)
    log_fh.write(header)
    log_fh.flush()

    proc = subprocess.Popen(
        cmd,
        cwd=str(cwd),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    assert proc.stdout is not None
    try:
        for line in proc.stdout:
            _safe_stdout(line)
            log_fh.write(line)
            log_fh.flush()
        return int(proc.wait(timeout=timeout))
    except subprocess.TimeoutExpired:
        proc.kill()
        msg = f"[ERROR] Command timed out after {timeout}s\n"
        _safe_stdout(msg)
        log_fh.write(msg)
        return 124


def _check_sukebei_health(proxy_url: str) -> tuple[bool, str]:
    try:
        with httpx.Client(
            proxy=proxy_url,
            timeout=httpx.Timeout(12.0, connect=8.0),
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/136.0.0.0"},
            follow_redirects=True,
        ) as c:
            r = c.get("https://sukebei.nyaa.si/?page=rss&c=1_1&q=ova")
            if r.status_code == 200 and "<rss" in r.text[:400]:
                return True, f"HTTP 200 ({len(r.content)}B)"
            return False, f"HTTP {r.status_code}"
    except Exception as exc:
        return False, f"{type(exc).__name__}: {exc}"


def _prune_old_logs(log_dir: Path, keep_days: int = 30) -> None:
    cutoff = time.time() - keep_days * 86400
    for p in log_dir.glob("sync_*.log"):
        try:
            if p.stat().st_mtime < cutoff:
                p.unlink()
        except OSError:
            pass


def _should_push_health(prev_health: dict[str, Any], new_health: dict[str, Any], *, heartbeat_hours: float = 20.0) -> bool:
    """Decide whether to push a lightweight health-only commit when no shards changed."""
    if not prev_health:
        return True
    prev_b = prev_health.get("bili") or {}
    new_b = new_health.get("bili") or {}
    prev_s = prev_health.get("sukebei") or {}
    new_s = new_health.get("sukebei") or {}
    if (
        prev_health.get("overall_status") != new_health.get("overall_status")
        or prev_b.get("status") != new_b.get("status")
        or prev_b.get("is_login") != new_b.get("is_login")
        or prev_b.get("consecutive_fails") != new_b.get("consecutive_fails")
        or prev_s.get("status") != new_s.get("status")
        or prev_s.get("consecutive_fails") != new_s.get("consecutive_fails")
    ):
        return True
    prev_ts = _parse_utc_iso(prev_health.get("updated_at_utc"))
    if prev_ts is None or (time.time() - prev_ts) >= heartbeat_hours * 3600.0:
        return True
    return False


def _write_local_health_txt(svc_root: Path, health: dict[str, Any]) -> None:
    b = health.get("bili") or {}
    s = health.get("sukebei") or {}
    lines = [
        f"anime-index-bot old-win10 Health Summary",
        f"Updated (UTC): {health.get('updated_at_utc')}",
        f"Overall:       {str(health.get('overall_status', '')).upper()}",
        f"Bilibili:      {b.get('status')} | login={b.get('is_login')} | pgc_ok={b.get('pgc_completed')} (pages={b.get('pgc_pages_used')}) | ups={b.get('ups_completed')}/{b.get('ups_total')} | extra_pages={b.get('catchup_extra_pages')} | fails={b.get('consecutive_fails')}",
        f"Sukebei NSFW:  {s.get('status')} | detail={s.get('health_detail')} | fails={s.get('consecutive_fails')}",
        f"Last Run:      {health.get('run', {}).get('duration_sec')}s | shards_changed={health.get('run', {}).get('shards_changed')}",
    ]
    if b.get("breaker_reason"):
        lines.append(f"Bili Breaker:  {b.get('breaker_reason')}")
    try:
        (svc_root / "HEALTH.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    except OSError:
        pass


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Unattended old-win10 closed-loop Bilibili + Sukebei sync runner")
    ap.add_argument("--repo-dir", default=str(Path(__file__).resolve().parent.parent))
    ap.add_argument("--repo-slug", default="Delva0/anime-index-bot")
    ap.add_argument("--git-exe", default=r"D:\Tools\mingit\cmd\git.exe")
    ap.add_argument("--ssh-exe", default=r"D:\Tools\mingit\usr\bin\ssh.exe")
    ap.add_argument("--uv-exe", default=r"D:\Tools\uv\uv.exe")
    ap.add_argument("--deploy-key", default=str(Path.home() / ".ssh" / "id_ed25519_anime_index_bot"))
    ap.add_argument("--proxy-host", default="127.0.0.1")
    ap.add_argument("--proxy-port", type=int, default=10808)
    ap.add_argument("--pgc-pages", type=int, default=12, help="Base Bili PGC pages per type (auto-scales on outages; 0 = full)")
    ap.add_argument("--max-ups", type=int, default=0, help="Optional cap on Bili UPs (0 = all T1-T3)")
    ap.add_argument("--max-catchup-pages", type=int, default=6, help="Max adaptive catch-up pages per UP (default: 6)")
    ap.add_argument("--bili-ep-limit", type=int, default=120, help="Gradual daily backfill cap for Bili PGC/UGC ep_map (default: 120 each)")
    ap.add_argument("--sukebei-max-minutes", type=float, default=25.0)
    ap.add_argument("--sukebei-limit", type=int, default=0, help="Optional cap on Sukebei targets (0 = all seasonal)")
    ap.add_argument("--skip-bili", action="store_true")
    ap.add_argument("--skip-sukebei", action="store_true")
    ap.add_argument("--no-push", action="store_true", help="Dry-run without pushing to GitHub")
    args = ap.parse_args(argv)

    run_t0 = time.monotonic()
    repo_dir = Path(args.repo_dir).resolve()
    svc_root = repo_dir.parent
    py_exe = Path(sys.executable).resolve()
    cli_exe = py_exe.parent / ("anime-index.exe" if sys.platform == "win32" else "anime-index")
    git_exe = args.git_exe if Path(args.git_exe).is_file() else "git"
    uv_exe = args.uv_exe if Path(args.uv_exe).is_file() else "uv"
    deploy_key = Path(args.deploy_key) if args.deploy_key else None
    proxy_url = f"http://{args.proxy_host}:{args.proxy_port}"

    state_file = svc_root / "state.json"
    health_rel = Path("manifest") / "health" / "oldpc_status.json"
    health_repo_path = repo_dir / health_rel

    log_dir = svc_root / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    _prune_old_logs(log_dir)
    stamp = _dt.datetime.now().strftime("%Y-%m-%d_%H%M%S")
    log_path = log_dir / f"sync_{stamp}.log"
    latest_log = log_dir / "latest.log"

    lock_path = svc_root / ".oldpc_sync.lock"
    if lock_path.exists():
        age = time.time() - lock_path.stat().st_mtime
        if age < 3 * 3600:
            _safe_stdout(f"[oldpc-sync] Another sync instance is active (lock age={age:.0f}s); exiting.\n")
            return 0
        lock_path.unlink(missing_ok=True)
    lock_path.write_text(f"{os.getpid()}\n{stamp}\n", encoding="utf-8")

    delta_root = svc_root / "_delta_tmp"
    bili_delta_json = delta_root / "bili_delta.json"
    bili_stats_json = delta_root / "bili_stats.json"
    bili_ep_delta_dir = delta_root / "bili_ep_shards"
    sukebei_delta_dir = delta_root / "sukebei_shards"
    sukebei_files_delta_dir = delta_root / "sukebei_files_shards"

    tunnel_srv, tunnel_port = _start_http_connect_tunnel(args.proxy_host, args.proxy_port, "ssh.github.com", 443)
    remote_url = f"ssh://git@127.0.0.1:{tunnel_port}/{args.repo_slug}.git"

    try:
        with open(log_path, "w", encoding="utf-8") as log_fh:
            def log(msg: str) -> None:
                line = f"[{_dt.datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n"
                _safe_stdout(line)
                log_fh.write(line)
                log_fh.flush()

            log(f"=== old-win10 closed-loop sync started (repo={repo_dir}, tunnel=127.0.0.1:{tunnel_port}) ===")
            git_env = _build_git_env(
                deploy_key=deploy_key,
                ssh_exe=args.ssh_exe,
                proxy_host=args.proxy_host,
                proxy_port=args.proxy_port,
            )
            direct_env = os.environ.copy()
            direct_env["PYTHONUTF8"] = "1"
            direct_env["PYTHONIOENCODING"] = "utf-8"
            for k in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
                direct_env.pop(k, None)

            # 1. Self-update repository from GitHub main over SSH Deploy Key tunnel
            rc = _run_cmd([git_exe, "fetch", remote_url, "main"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=180)
            if rc != 0:
                log(f"[ERROR] git fetch main failed (rc={rc}); aborting cleanly.")
                return rc
            _run_cmd([git_exe, "reset", "--hard", "FETCH_HEAD"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)
            _run_cmd([uv_exe, "pip", "install", "--python", str(py_exe), "--no-deps", "-e", "."], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=120)

            if delta_root.exists():
                shutil.rmtree(delta_root, ignore_errors=True)
            delta_root.mkdir(parents=True, exist_ok=True)

            # Load persistent local state (watermarks + failure counters)
            local_state = _load_json_safe(state_file)
            local_state.setdefault("version", 1)
            local_state.setdefault("up_watermarks", {})

            # 2. Bilibili Direct Domestic-IP Incremental Sync (with self-healing watermarks)
            has_bili_delta = False
            bili_delta_count = 0
            bili_health: dict[str, Any] = {
                "status": "skipped",
                "is_login": bool(local_state.get("bili_last_is_login", True)),
                "login_failed_since_utc": local_state.get("bili_login_failed_since_utc"),
                "pgc_completed": False,
                "pgc_pages_used": args.pgc_pages,
                "ups_completed": 0,
                "ups_total": 0,
                "catchup_extra_pages": 0,
                "items_updated": 0,
                "breaker_tripped": False,
                "breaker_reason": "",
                "last_pgc_ok_utc": _utc_iso(local_state["bili_pgc_last_ok_ts"]) if local_state.get("bili_pgc_last_ok_ts") else None,
                "last_up_ok_utc": _utc_iso(local_state["bili_up_last_ok_ts"]) if local_state.get("bili_up_last_ok_ts") else None,
                "consecutive_fails": int(local_state.get("bili_consecutive_fails") or 0),
            }
            if not args.skip_bili:
                log(">>> Step 1: Bilibili direct domestic-IP self-healing sync")
                bili_cmd = [
                    str(cli_exe),
                    "sync-bilibili",
                    "--manifest-dir", "manifest",
                    "--out-web-json", str(bili_delta_json),
                    "--state-file", str(state_file),
                    "--stats-json", str(bili_stats_json),
                    "--bangumi-data-proxy", proxy_url,
                    "--pgc-pages", str(args.pgc_pages),
                    "--max-catchup-pages", str(args.max_catchup_pages),
                ]
                if args.max_ups > 0:
                    bili_cmd.extend(["--max-ups", str(args.max_ups)])
                rc_b = _run_cmd(bili_cmd, cwd=repo_dir, env=direct_env, log_fh=log_fh, timeout=1500)
                # Reload state_file updated atomically by sync-bilibili
                local_state = _load_json_safe(state_file)
                bstats = _load_json_safe(bili_stats_json)

                if rc_b == 0 and bili_delta_json.is_file():
                    try:
                        bobj = json.loads(bili_delta_json.read_text(encoding="utf-8"))
                        bili_delta_count = len(bobj)
                        has_bili_delta = bili_delta_count > 0
                        log(f"Bilibili delta items: {bili_delta_count}")
                    except Exception as exc:
                        log(f"[WARN] Failed to parse Bilibili delta JSON: {exc}")

                if rc_b != 0 or not bstats:
                    bili_status = "error"
                    bili_fails = int(local_state.get("bili_consecutive_fails") or 0) + 1
                    is_login = bool(bstats.get("is_login", False))
                else:
                    is_login = bool(bstats.get("is_login", False))
                    tripped = bool(bstats.get("breaker_tripped", False))
                    if not is_login:
                        bili_status = "auth_expired"
                        bili_fails = int(local_state.get("bili_consecutive_fails") or 0) + 1
                        if not local_state.get("bili_login_failed_since_utc"):
                            local_state["bili_login_failed_since_utc"] = _utc_iso()
                    elif tripped:
                        bili_status = "rate_limited"
                        bili_fails = int(local_state.get("bili_consecutive_fails") or 0) + 1
                        local_state["bili_login_failed_since_utc"] = None
                    else:
                        bili_status = "ok"
                        bili_fails = 0
                        local_state["bili_login_failed_since_utc"] = None

                local_state["bili_last_is_login"] = is_login
                local_state["bili_consecutive_fails"] = bili_fails
                bili_health = {
                    "status": bili_status,
                    "is_login": is_login,
                    "login_failed_since_utc": local_state.get("bili_login_failed_since_utc"),
                    "pgc_completed": bool(bstats.get("pgc_completed", False)),
                    "pgc_pages_used": int(bstats.get("pgc_pages_used", args.pgc_pages)),
                    "ups_completed": int(bstats.get("ups_completed", 0)),
                    "ups_total": int(bstats.get("ups_total", 0)),
                    "catchup_extra_pages": int(bstats.get("catchup_extra_pages", 0)),
                    "items_updated": bili_delta_count,
                    "breaker_tripped": bool(bstats.get("breaker_tripped", False)),
                    "breaker_reason": str(bstats.get("breaker_reason") or ""),
                    "last_pgc_ok_utc": _utc_iso(local_state["bili_pgc_last_ok_ts"]) if local_state.get("bili_pgc_last_ok_ts") else None,
                    "last_up_ok_utc": _utc_iso(local_state["bili_up_last_ok_ts"]) if local_state.get("bili_up_last_ok_ts") else None,
                    "consecutive_fails": bili_fails,
                }

                # Gradual Schema v4 per-episode `ep_map` backfill for Bilibili PGC & UGC (only if no 412 tripped)
                if bili_status == "ok" and args.bili_ep_limit > 0:
                    log(f">>> Step 1B: Bilibili Schema v4 per-episode ep_map backfill (limit={args.bili_ep_limit})")
                    _run_cmd(
                        [
                            str(cli_exe), "resolve-episodes", "--kind", "bili-pgc",
                            "--manifest-dir", "manifest", "--out-shards-dir", str(bili_ep_delta_dir),
                            "--limit", str(args.bili_ep_limit),
                        ],
                        cwd=repo_dir, env=direct_env, log_fh=log_fh, timeout=600,
                    )
                    _run_cmd(
                        [
                            str(cli_exe), "resolve-episodes", "--kind", "bili-ugc",
                            "--manifest-dir", "manifest", "--out-shards-dir", str(bili_ep_delta_dir),
                            "--limit", str(args.bili_ep_limit),
                        ],
                        cwd=repo_dir, env=direct_env, log_fh=log_fh, timeout=600,
                    )

            has_bili_ep_delta = bili_ep_delta_dir.is_dir() and any(bili_ep_delta_dir.glob("*.jsonl"))

            # 3. Sukebei NSFW Incremental Sync (via local proxy, health-gated)
            has_sukebei_delta = False
            sukebei_shards_cnt = 0
            sukebei_health: dict[str, Any] = {
                "status": "skipped",
                "health_detail": "skipped",
                "delta_shards": 0,
                "last_ok_utc": _utc_iso(local_state["sukebei_last_ok_ts"]) if local_state.get("sukebei_last_ok_ts") else None,
                "consecutive_fails": int(local_state.get("sukebei_consecutive_fails") or 0),
            }
            if not args.skip_sukebei:
                ok_sk, detail_sk = _check_sukebei_health(proxy_url)
                if not ok_sk:
                    log(f"[WARN] Sukebei proxy route unhealthy ({detail_sk}); skipping NSFW sync this run.")
                    sk_fails = int(local_state.get("sukebei_consecutive_fails") or 0) + 1
                    local_state["sukebei_consecutive_fails"] = sk_fails
                    sukebei_health = {
                        "status": "proxy_unhealthy",
                        "health_detail": detail_sk,
                        "delta_shards": 0,
                        "last_ok_utc": _utc_iso(local_state["sukebei_last_ok_ts"]) if local_state.get("sukebei_last_ok_ts") else None,
                        "consecutive_fails": sk_fails,
                    }
                else:
                    log(f">>> Step 2: Sukebei NSFW incremental sync (health={detail_sk})")
                    cur_year = _dt.date.today().year
                    prev_year = cur_year - 1
                    sk_cmd = [
                        str(cli_exe),
                        "sync",
                        "--manifest-dir", "manifest",
                        "--out-shards-dir", str(sukebei_delta_dir),
                        "--aired-only",
                        "--nsfw-only",
                        "--year", str(cur_year),
                        "--year", str(prev_year),
                        "--refresh-missing",
                        "--tracker", "sukebei",
                        "--proxy", proxy_url,
                        "--concurrency", "2",
                        "--max-minutes", str(args.sukebei_max_minutes),
                    ]
                    if args.sukebei_limit > 0:
                        sk_cmd.extend(["--limit", str(args.sukebei_limit)])
                    rc_s = _run_cmd(sk_cmd, cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=int(args.sukebei_max_minutes * 60 + 300))
                    if rc_s == 0:
                        shards_found = list(sukebei_delta_dir.glob("*.jsonl")) if sukebei_delta_dir.is_dir() else []
                        sukebei_shards_cnt = len(shards_found)
                        has_sukebei_delta = sukebei_shards_cnt > 0
                        local_state["sukebei_last_ok_ts"] = int(time.time())
                        local_state["sukebei_consecutive_fails"] = 0
                        sukebei_health = {
                            "status": "ok",
                            "health_detail": detail_sk,
                            "delta_shards": sukebei_shards_cnt,
                            "last_ok_utc": _utc_iso(local_state["sukebei_last_ok_ts"]),
                            "consecutive_fails": 0,
                        }
                        log(f"Sukebei sync OK (delta_shards={sukebei_shards_cnt})")
                        # Resolve `.torrent` per-episode file paths for seasonal NSFW Sukebei torrents (Schema v4)
                        log(">>> Step 2B: Sukebei NSFW Schema v4 `.torrent` file-tree resolution (seasonal)")
                        _run_cmd(
                            [
                                str(cli_exe), "resolve-episodes", "--kind", "bt",
                                "--manifest-dir", "manifest", "--out-shards-dir", str(sukebei_files_delta_dir),
                                "--nsfw-only", "--only-sukebei",
                                "--year", str(cur_year), "--year", str(prev_year),
                                "--top-k", "3", "--concurrency", "2", "--max-minutes", "8",
                                "--proxy", proxy_url,
                            ],
                            cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=600,
                        )
                        # Gradual self-completing historical Sukebei `.torrent` trickle (becomes <1s no-op once 100% done)
                        log(">>> Step 2C: Sukebei historical Schema v4 `.torrent` trickle (max 10m)")
                        _run_cmd(
                            [
                                str(cli_exe), "resolve-episodes", "--kind", "bt",
                                "--manifest-dir", "manifest", "--out-shards-dir", str(sukebei_files_delta_dir),
                                "--only-sukebei",
                                "--top-k", "2", "--concurrency", "2", "--max-minutes", "10",
                                "--proxy", proxy_url,
                            ],
                            cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=780,
                        )
                    else:
                        sk_fails = int(local_state.get("sukebei_consecutive_fails") or 0) + 1
                        local_state["sukebei_consecutive_fails"] = sk_fails
                        sukebei_health = {
                            "status": "error",
                            "health_detail": f"exit={rc_s}",
                            "delta_shards": 0,
                            "last_ok_utc": _utc_iso(local_state["sukebei_last_ok_ts"]) if local_state.get("sukebei_last_ok_ts") else None,
                            "consecutive_fails": sk_fails,
                        }
                        log(f"[WARN] Sukebei sync failed (rc={rc_s})")

            overall_ok = (
                bili_health["status"] in ("ok", "skipped")
                and sukebei_health["status"] in ("ok", "skipped")
            )
            health_payload: dict[str, Any] = {
                "schema_version": 1,
                "runner": "old-win10",
                "updated_at_utc": _utc_iso(),
                "overall_status": "ok" if overall_ok else "degraded",
                "bili": bili_health,
                "sukebei": sukebei_health,
                "run": {
                    "duration_sec": round(time.monotonic() - run_t0, 1),
                    "shards_changed": False,
                },
            }
            _save_json_atomic(state_file, local_state)
            _write_local_health_txt(svc_root, health_payload)

            # 4. Conflict-Free Replay, Strict Verification & Push Loop (shards + health telemetry)
            _run_cmd([git_exe, "config", "user.name", "anime-index-oldpc[bot]"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=30)
            _run_cmd([git_exe, "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=30)

            today_str = _dt.date.today().isoformat()
            for attempt in range(1, 6):
                log(f">>> Step 3: Conflict-free merge, telemetry & push attempt {attempt}/5")
                if _run_cmd([git_exe, "fetch", remote_url, "main"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=180) != 0:
                    continue
                _run_cmd([git_exe, "reset", "--hard", "FETCH_HEAD"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)
                prev_health = _load_json_safe(health_repo_path)

                merge_inputs: list[str] = []
                if has_sukebei_delta:
                    merge_inputs.append(str(sukebei_delta_dir))
                if sukebei_files_delta_dir.is_dir() and any(sukebei_files_delta_dir.glob("*.jsonl")):
                    merge_inputs.append(str(sukebei_files_delta_dir))
                if has_bili_ep_delta:
                    merge_inputs.append(str(bili_ep_delta_dir))

                if merge_inputs:
                    rc_m = _run_cmd(
                        [str(cli_exe), "merge-shards", "--manifest-dir", "manifest", *merge_inputs],
                        cwd=repo_dir,
                        env=direct_env,
                        log_fh=log_fh,
                        timeout=300,
                    )
                    if rc_m != 0:
                        log(f"[ERROR] merge-shards failed (rc={rc_m}); aborting.")
                        return rc_m

                if has_bili_delta:
                    rc_i = _run_cmd(
                        [str(cli_exe), "import-web", "--manifest-dir", "manifest", "--source", str(bili_delta_json), "--no-upgrade-schema"],
                        cwd=repo_dir,
                        env=direct_env,
                        log_fh=log_fh,
                        timeout=300,
                    )
                    if rc_i != 0:
                        log(f"[ERROR] import-web failed (rc={rc_i}); aborting.")
                        return rc_i

                _run_cmd([git_exe, "add", "manifest/shards/"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)
                shards_changed = (
                    subprocess.run([git_exe, "diff", "--cached", "--quiet"], cwd=str(repo_dir), env=git_env).returncode != 0
                )
                health_payload["updated_at_utc"] = _utc_iso()
                health_payload["run"]["duration_sec"] = round(time.monotonic() - run_t0, 1)
                health_payload["run"]["shards_changed"] = shards_changed
                _write_local_health_txt(svc_root, health_payload)

                need_health_push = shards_changed or _should_push_health(prev_health, health_payload)
                if not need_health_push:
                    log("No manifest shard changes and health heartbeat is fresh; exiting cleanly.")
                    return 0

                if shards_changed:
                    rc_v = _run_cmd(
                        [str(cli_exe), "verify", "--strict", "--manifest-dir", "manifest"],
                        cwd=repo_dir,
                        env=direct_env,
                        log_fh=log_fh,
                        timeout=600,
                    )
                    if rc_v != 0:
                        log(f"[ERROR] Strict manifest verification FAILED (rc={rc_v}); refusing to push!")
                        return rc_v

                _save_json_atomic(health_repo_path, health_payload)
                _run_cmd([git_exe, "add", str(health_rel)], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)

                if args.no_push:
                    log("[DRY-RUN] --no-push set; skipping commit/push and resetting workspace.")
                    _run_cmd([git_exe, "reset", "--hard", "FETCH_HEAD"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)
                    return 0

                if shards_changed:
                    parts: list[str] = []
                    if has_bili_delta:
                        parts.append("bili")
                    if has_sukebei_delta:
                        parts.append("nsfw")
                    commit_msg = f"chore(manifest): oldpc {'+'.join(parts)} incremental sync ({today_str})"
                else:
                    commit_msg = f"chore(health): oldpc heartbeat [{health_payload['overall_status']}] ({today_str})"

                if _run_cmd([git_exe, "commit", "-m", commit_msg], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60) != 0:
                    return 1
                if _run_cmd([git_exe, "push", remote_url, "HEAD:refs/heads/main"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=180) == 0:
                    log(f"=== SUCCESS: Pushed `{commit_msg}` to main ===")
                    return 0
                log(f"[WARN] git push raced with upstream (attempt {attempt}); will re-fetch and replay cleanly.")
                time.sleep(3.0)

            log("[ERROR] Exhausted 5 push attempts due to concurrent upstream writes.")
            return 1
    finally:
        try:
            tunnel_srv.close()
        except OSError:
            pass
        if delta_root.exists():
            shutil.rmtree(delta_root, ignore_errors=True)
        if log_path.exists():
            try:
                shutil.copyfile(log_path, latest_log)
            except OSError:
                pass
        lock_path.unlink(missing_ok=True)


if __name__ == "__main__":
    raise SystemExit(main())
