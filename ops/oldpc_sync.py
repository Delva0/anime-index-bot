"""Self-healing unattended runner for `old-win10` (domestic residential IP + local proxy).

Handles ONLY what GitHub Actions cloud runners cannot reliably reach:
  1. Bilibili incremental sync (PGC index + curated T1-T3 UP spaces) over direct domestic IP (`trust_env=False`)
  2. Sukebei NSFW incremental sync over local proxy (`http://127.0.0.1:10808`) when proxy route is healthy
  3. Conflict-free monotonic replay & `git push` to `Delva0/anime-index-bot` over an embedded local
     ephemeral TCP -> HTTP CONNECT tunnel to `ssh.github.com:443` (using MinGit OpenSSH + Deploy Key,
     avoiding Win32-OpenSSH ProxyCommand pipe hangs on Win10 1607).

Safe against occasional power-offs (paired with Windows Task Scheduler `StartWhenAvailable=True`),
non-Unicode `cp932` locale (`PYTHONUTF8=1`), and push races with GitHub Actions.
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
    ap.add_argument("--pgc-pages", type=int, default=12, help="Bili PGC pages per type (default: 12 newest; 0 = full)")
    ap.add_argument("--max-ups", type=int, default=0, help="Optional cap on Bili UPs (0 = all T1-T3)")
    ap.add_argument("--sukebei-max-minutes", type=float, default=25.0)
    ap.add_argument("--sukebei-limit", type=int, default=0, help="Optional cap on Sukebei targets (0 = all seasonal)")
    ap.add_argument("--skip-bili", action="store_true")
    ap.add_argument("--skip-sukebei", action="store_true")
    ap.add_argument("--no-push", action="store_true", help="Dry-run without pushing to GitHub")
    args = ap.parse_args(argv)

    repo_dir = Path(args.repo_dir).resolve()
    py_exe = Path(sys.executable).resolve()
    cli_exe = py_exe.parent / ("anime-index.exe" if sys.platform == "win32" else "anime-index")
    git_exe = args.git_exe if Path(args.git_exe).is_file() else "git"
    uv_exe = args.uv_exe if Path(args.uv_exe).is_file() else "uv"
    deploy_key = Path(args.deploy_key) if args.deploy_key else None
    proxy_url = f"http://{args.proxy_host}:{args.proxy_port}"

    log_dir = repo_dir.parent / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    _prune_old_logs(log_dir)
    stamp = _dt.datetime.now().strftime("%Y-%m-%d_%H%M%S")
    log_path = log_dir / f"sync_{stamp}.log"
    latest_log = log_dir / "latest.log"

    lock_path = repo_dir.parent / ".oldpc_sync.lock"
    if lock_path.exists():
        age = time.time() - lock_path.stat().st_mtime
        if age < 3 * 3600:
            print(f"[oldpc-sync] Another sync instance is active (lock age={age:.0f}s); exiting.", flush=True)
            return 0
        lock_path.unlink(missing_ok=True)
    lock_path.write_text(f"{os.getpid()}\n{stamp}\n", encoding="utf-8")

    delta_root = repo_dir.parent / "_delta_tmp"
    bili_delta_json = delta_root / "bili_delta.json"
    sukebei_delta_dir = delta_root / "sukebei_shards"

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

            # 2. Bilibili Direct Domestic-IP Incremental Sync
            has_bili_delta = False
            if not args.skip_bili:
                log(">>> Step 1: Bilibili direct domestic-IP incremental sync")
                bili_cmd = [
                    str(cli_exe),
                    "sync-bilibili",
                    "--manifest-dir", "manifest",
                    "--out-web-json", str(bili_delta_json),
                    "--bangumi-data-proxy", proxy_url,
                    "--pgc-pages", str(args.pgc_pages),
                ]
                if args.max_ups > 0:
                    bili_cmd.extend(["--max-ups", str(args.max_ups)])
                rc_b = _run_cmd(bili_cmd, cwd=repo_dir, env=direct_env, log_fh=log_fh, timeout=1200)
                if rc_b == 0 and bili_delta_json.is_file():
                    try:
                        bobj = json.loads(bili_delta_json.read_text(encoding="utf-8"))
                        has_bili_delta = bool(bobj)
                        log(f"Bilibili delta items: {len(bobj)}")
                    except Exception as exc:
                        log(f"[WARN] Failed to parse Bilibili delta JSON: {exc}")
                else:
                    log(f"[WARN] Bilibili sync exited with rc={rc_b}; continuing to Sukebei.")

            # 3. Sukebei NSFW Incremental Sync (via local proxy, health-gated)
            has_sukebei_delta = False
            if not args.skip_sukebei:
                ok_sk, detail_sk = _check_sukebei_health(proxy_url)
                if not ok_sk:
                    log(f"[WARN] Sukebei proxy route unhealthy ({detail_sk}); skipping NSFW sync this run.")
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
                    if rc_s == 0 and sukebei_delta_dir.is_dir() and any(sukebei_delta_dir.glob("*.jsonl")):
                        has_sukebei_delta = True
                        log(f"Sukebei delta shards produced: {len(list(sukebei_delta_dir.glob('*.jsonl')))}")
                    else:
                        log(f"Sukebei sync finished (rc={rc_s}, delta={has_sukebei_delta})")

            if not has_bili_delta and not has_sukebei_delta:
                log("No new Bilibili or Sukebei deltas produced; exiting cleanly.")
                return 0

            # 4. Conflict-Free Replay, Strict Verification & Push Loop
            _run_cmd([git_exe, "config", "user.name", "anime-index-oldpc[bot]"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=30)
            _run_cmd([git_exe, "config", "user.email", "41898282+github-actions[bot]@users.noreply.github.com"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=30)

            today_str = _dt.date.today().isoformat()
            parts: list[str] = []
            if has_bili_delta:
                parts.append("bili")
            if has_sukebei_delta:
                parts.append("nsfw")
            commit_msg = f"chore(manifest): oldpc {'+'.join(parts)} incremental sync ({today_str})"

            for attempt in range(1, 6):
                log(f">>> Step 3: Conflict-free merge & push attempt {attempt}/5")
                if _run_cmd([git_exe, "fetch", remote_url, "main"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=180) != 0:
                    continue
                _run_cmd([git_exe, "reset", "--hard", "FETCH_HEAD"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)

                if has_sukebei_delta:
                    rc_m = _run_cmd(
                        [str(cli_exe), "merge-shards", "--manifest-dir", "manifest", str(sukebei_delta_dir)],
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
                diff_rc = subprocess.run([git_exe, "diff", "--cached", "--quiet"], cwd=str(repo_dir), env=git_env).returncode
                if diff_rc == 0:
                    log("After monotonic merge, no manifest shard changes remain; exiting cleanly.")
                    return 0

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

                if args.no_push:
                    log("[DRY-RUN] --no-push set; skipping commit/push and resetting workspace.")
                    _run_cmd([git_exe, "reset", "--hard", "FETCH_HEAD"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60)
                    return 0

                if _run_cmd([git_exe, "commit", "-m", commit_msg], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=60) != 0:
                    return 1
                if _run_cmd([git_exe, "push", remote_url, "HEAD:refs/heads/main"], cwd=repo_dir, env=git_env, log_fh=log_fh, timeout=180) == 0:
                    log("=== SUCCESS: Pushed verified manifest updates to main ===")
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
