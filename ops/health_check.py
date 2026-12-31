"""Cloud health watchdog & rolling GitHub Issue alerter for `anime-index-bot`.

Monitors BOTH sides of the closed-loop pipeline:
  1. `old-win10` runner health (`manifest/health/oldpc_status.json`):
     - Heartbeat staleness (> 48h -> runner powered off / crashed / disconnected)
     - Bilibili `SESSDATA` expiration (`is_login == False` / `status == "auth_expired"`)
     - Persistent Bilibili 412 / error streaks (`consecutive_fails >= 2`)
     - Persistent Sukebei proxy failures (`consecutive_fails >= 2`)
  2. GitHub Actions core workflows (`sync-seasonal.yml`, `sync-youtube.yml`,
     `update-catalog.yml`, `publish-pool.yml`, `verify-pr.yml`) latest run conclusions.

Manages ONE rolling GitHub Issue labeled `ops-alert` (creates on alert, updates in-place
without daily spam, comments only when the active alert set changes, and automatically
closes with a recovery note once all checks return green).
"""

from __future__ import annotations

import argparse
import datetime as _dt
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx

ALERT_LABEL = "ops-alert"
ALERT_TITLE = "[Ops Alert] anime-index-bot 同步健康告警"
MONITORED_WORKFLOWS = (
    ("sync-seasonal.yml", "Sync Seasonal Anime"),
    ("sync-youtube.yml", "Sync YouTube Official"),
    ("update-catalog.yml", "Update Bangumi Catalog"),
    ("publish-pool.yml", "Publish Compiled Pool Release"),
    ("verify-pr.yml", "Verify PR & Manifest"),
)


@dataclass(frozen=True)
class HealthAlert:
    code: str
    severity: str  # "critical" | "warning"
    summary: str
    action: str


def _parse_utc(ts_str: str | None) -> _dt.datetime | None:
    if not ts_str:
        return None
    try:
        return _dt.datetime.fromisoformat(str(ts_str).replace("Z", "+00:00")).astimezone(_dt.timezone.utc)
    except Exception:
        return None


def evaluate_oldpc_health(
    health: dict[str, Any] | None,
    *,
    now_utc: _dt.datetime | None = None,
    stale_hours: float = 48.0,
) -> list[HealthAlert]:
    """Pure offline evaluation of `manifest/health/oldpc_status.json`."""
    now = now_utc or _dt.datetime.now(_dt.timezone.utc)
    alerts: list[HealthAlert] = []
    if not health:
        alerts.append(
            HealthAlert(
                code="oldpc_no_heartbeat",
                severity="warning",
                summary="`manifest/health/oldpc_status.json` 尚未上报心跳（老机器尚未完成首次遥测推送）。",
                action="确认 `old-win10` 计划任务 `AnimeIndexOldPCSync` 已运行一次。",
            )
        )
        return alerts

    updated_dt = _parse_utc(health.get("updated_at_utc"))
    if updated_dt is None:
        alerts.append(
            HealthAlert(
                code="oldpc_invalid_timestamp",
                severity="warning",
                summary="老机器健康心跳缺少有效时间戳 `updated_at_utc`。",
                action="检查 `old-win10` `D:\\Services\\anime-index-bot\\logs\\latest.log`。",
            )
        )
    else:
        age_h = (now - updated_dt).total_seconds() / 3600.0
        if age_h > stale_hours:
            alerts.append(
                HealthAlert(
                    code="oldpc_offline",
                    severity="warning",
                    summary=f"`old-win10` 已连续 **{age_h:.1f} 小时**未上报心跳（上次: `{health.get('updated_at_utc')}`）。",
                    action="若老机器关机/断网，重新开机后 Windows 计划任务（`StartWhenAvailable`）会自动补跑，且水位线会自动翻页追平断档；若一直开机请检查网络或 `logs\\latest.log`。",
                )
            )

    bili = health.get("bili") or {}
    b_status = str(bili.get("status") or "")
    b_fails = int(bili.get("consecutive_fails") or 0)
    if b_status == "auth_expired" or bili.get("is_login") is False:
        since = bili.get("login_failed_since_utc") or health.get("updated_at_utc") or "unknown"
        alerts.append(
            HealthAlert(
                code="bili_auth_expired",
                severity="critical",
                summary=f"B 站登录凭证 `SESSDATA` 已过期（始于 `{since}`），121 个 UP 空间同步已暂停（PGC 公开索引仍正常）。",
                action="更新 `old-win10` 的 `C:\\Users\\Delva\\.bilibili-cli\\credential.json`；恢复登录后水位线会自动多页补齐空窗期全部投稿。",
            )
        )
    elif b_status == "rate_limited" and b_fails >= 2:
        alerts.append(
            HealthAlert(
                code="bili_rate_limited",
                severity="warning",
                summary=f"B 站已连续 **{b_fails} 次**触发 4xx/412 熔断（`{bili.get('breaker_reason') or 'HTTP 412'}`）。",
                action="检查老机器是否直连国内宽带、或近期是否存在其他脚本高频扫 B 站接口。",
            )
        )
    elif b_status == "error" and b_fails >= 2:
        alerts.append(
            HealthAlert(
                code="bili_error",
                severity="warning",
                summary=f"B 站增量同步已连续失败 **{b_fails} 次**。",
                action="检查 `old-win10` `D:\\Services\\anime-index-bot\\logs\\latest.log`。",
            )
        )

    sk = health.get("sukebei") or {}
    s_status = str(sk.get("status") or "")
    s_fails = int(sk.get("consecutive_fails") or 0)
    if s_status == "proxy_unhealthy" and s_fails >= 2:
        alerts.append(
            HealthAlert(
                code="sukebei_proxy_unhealthy",
                severity="warning",
                summary=f"`old-win10` 代理连续 **{s_fails} 次**无法连通 `sukebei.nyaa.si`（`{sk.get('health_detail')}`）。",
                action="在 `old-win10` 的 `v2rayN` 切换一条不屏蔽 `sukebei.nyaa.si` 的出口节点；切换后会自动补齐当年/去年全部 NSFW 缺口。",
            )
        )
    elif s_status == "error" and s_fails >= 2:
        alerts.append(
            HealthAlert(
                code="sukebei_error",
                severity="warning",
                summary=f"Sukebei NSFW 同步连续失败 **{s_fails} 次**（`{sk.get('health_detail')}`）。",
                action="检查 `old-win10` `D:\\Services\\anime-index-bot\\logs\\latest.log`。",
            )
        )

    return alerts


def evaluate_workflow_runs(latest_runs: dict[str, dict[str, Any]]) -> list[HealthAlert]:
    """Evaluate latest completed GitHub Actions workflow runs."""
    alerts: list[HealthAlert] = []
    for wf_file, wf_name in MONITORED_WORKFLOWS:
        run = latest_runs.get(wf_file)
        if not run:
            continue
        concl = str(run.get("conclusion") or "").lower()
        if concl in ("failure", "timed_out", "startup_failure"):
            url = str(run.get("html_url") or "")
            updated = str(run.get("updated_at") or "")
            alerts.append(
                HealthAlert(
                    code=f"workflow_failed:{wf_file}",
                    severity="critical",
                    summary=f"GitHub Actions 工作流 **{wf_name}**（`{wf_file}`）最近一次运行失败（`{concl}`，{updated}）：{url}",
                    action="点开上方链接查看失败日志（若是 `Sync YouTube Official` 请检查 `YOUTUBE_API_KEY` 配额或有效性）。",
                )
            )
    return alerts


def render_alert_body(
    alerts: list[HealthAlert],
    health: dict[str, Any] | None,
    *,
    now_utc: _dt.datetime,
) -> str:
    codes = sorted(a.code for a in alerts)
    lines = [
        f"<!-- ops-alert-codes:{','.join(codes)} -->",
        f"自动健康巡检发现 **{len(alerts)} 项异常**（检查时间：`{now_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}`）。",
        "全部恢复后本 Issue 将自动关闭，无需手动维护。",
        "",
        "### 当前告警",
    ]
    for a in alerts:
        icon = "🔴" if a.severity == "critical" else "🟡"
        lines.append(f"- {icon} **`{a.code}`**: {a.summary}")
        lines.append(f"  - 处理建议：{a.action}")

    if health:
        b = health.get("bili") or {}
        s = health.get("sukebei") or {}
        lines.extend([
            "",
            "### `old-win10` 最新心跳快照",
            f"- 上报时间：`{health.get('updated_at_utc')}`（总状态：`{health.get('overall_status')}`）",
            f"- B 站：`{b.get('status')}` | `is_login={b.get('is_login')}` | PGC上次成功 `{b.get('last_pgc_ok_utc')}` | UP上次成功 `{b.get('last_up_ok_utc')}` | 连续失败 `{b.get('consecutive_fails')}`",
            f"- Sukebei：`{s.get('status')}` | `{s.get('health_detail')}` | 上次成功 `{s.get('last_ok_utc')}` | 连续失败 `{s.get('consecutive_fails')}`",
        ])
    return "\n".join(lines) + "\n"


def _extract_codes_marker(body: str | None) -> list[str]:
    if not body:
        return []
    first = body.splitlines()[0].strip() if body.splitlines() else ""
    prefix = "<!-- ops-alert-codes:"
    if first.startswith(prefix) and first.endswith("-->"):
        inner = first[len(prefix) : -3].strip()
        return sorted(c.strip() for c in inner.split(",") if c.strip())
    return []


def fetch_latest_workflow_runs(client: httpx.Client, repo: str) -> dict[str, dict[str, Any]]:
    out: dict[str, dict[str, Any]] = {}
    for wf_file, _ in MONITORED_WORKFLOWS:
        try:
            r = client.get(
                f"https://api.github.com/repos/{repo}/actions/workflows/{wf_file}/runs",
                params={"branch": "main", "status": "completed", "per_page": 1},
            )
            if r.status_code == 200:
                runs = (r.json().get("workflow_runs") or [])
                if runs:
                    out[wf_file] = runs[0]
        except Exception:
            continue
    return out


def sync_github_alert_issue(
    client: httpx.Client,
    repo: str,
    alerts: list[HealthAlert],
    health: dict[str, Any] | None,
    *,
    now_utc: _dt.datetime,
) -> str:
    """Create, update, or auto-close the single rolling `ops-alert` GitHub Issue."""
    # Ensure label exists
    lbl_r = client.get(f"https://api.github.com/repos/{repo}/labels/{ALERT_LABEL}")
    if lbl_r.status_code == 404:
        client.post(
            f"https://api.github.com/repos/{repo}/labels",
            json={"name": ALERT_LABEL, "color": "d93f0b", "description": "Automated sync health alert"},
        )

    open_r = client.get(
        f"https://api.github.com/repos/{repo}/issues",
        params={"state": "open", "labels": ALERT_LABEL, "per_page": 5},
    )
    open_r.raise_for_status()
    existing = [it for it in open_r.json() if "pull_request" not in it]
    target = existing[0] if existing else None

    if not alerts:
        if target is None:
            return "all_green_no_issue"
        num = target["number"]
        client.post(
            f"https://api.github.com/repos/{repo}/issues/{num}/comments",
            json={"body": f"✅ 巡检通过（`{now_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}`）：所有云端与 `old-win10` 同步链路已恢复健康，自动关闭本告警。"},
        )
        client.patch(
            f"https://api.github.com/repos/{repo}/issues/{num}",
            json={"state": "closed"},
        )
        return f"closed_issue:#{num}"

    new_codes = sorted(a.code for a in alerts)
    body = render_alert_body(alerts, health, now_utc=now_utc)
    if target is None:
        cr = client.post(
            f"https://api.github.com/repos/{repo}/issues",
            json={"title": ALERT_TITLE, "body": body, "labels": [ALERT_LABEL]},
        )
        cr.raise_for_status()
        return f"created_issue:#{cr.json()['number']}"

    num = target["number"]
    prev_codes = _extract_codes_marker(target.get("body"))
    client.patch(
        f"https://api.github.com/repos/{repo}/issues/{num}",
        json={"title": ALERT_TITLE, "body": body},
    )
    if prev_codes != new_codes:
        client.post(
            f"https://api.github.com/repos/{repo}/issues/{num}/comments",
            json={"body": f"⚠️ 告警集合发生变化（`{now_utc.strftime('%Y-%m-%dT%H:%M:%SZ')}`）：`{', '.join(new_codes)}`"},
        )
        return f"updated_and_commented:#{num}"
    return f"updated_in_place:#{num}"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Health watchdog & rolling GitHub Issue alerter")
    ap.add_argument("--repo", default=os.environ.get("GITHUB_REPOSITORY", "Delva0/anime-index-bot"))
    ap.add_argument("--health-file", default="manifest/health/oldpc_status.json")
    ap.add_argument("--stale-hours", type=float, default=48.0)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    now_utc = _dt.datetime.now(_dt.timezone.utc)
    hpath = Path(args.health_file)
    health: dict[str, Any] | None = None
    if hpath.is_file():
        try:
            health = json.loads(hpath.read_text(encoding="utf-8"))
        except Exception:
            health = None

    alerts = evaluate_oldpc_health(health, now_utc=now_utc, stale_hours=args.stale_hours)
    token = (os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN") or "").strip()

    if token:
        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/vnd.github+json",
            "User-Agent": "anime-index-bot-watchdog/1.0",
        }
        with httpx.Client(headers=headers, timeout=20.0) as client:
            runs = fetch_latest_workflow_runs(client, args.repo)
            alerts.extend(evaluate_workflow_runs(runs))
            print(f"[health-check] alerts={len(alerts)} ({[a.code for a in alerts]})", flush=True)
            if not args.dry_run:
                action = sync_github_alert_issue(client, args.repo, alerts, health, now_utc=now_utc)
                print(f"[health-check] issue_action={action}", flush=True)
    else:
        print(f"[health-check] offline/no-token alerts={len(alerts)} ({[a.code for a in alerts]})", flush=True)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
