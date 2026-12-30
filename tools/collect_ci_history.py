#!/usr/bin/env python3
"""Collect recent GitHub Actions CI & Trybot history with infra failure classification.

Queries the GitHub REST API (stdlib only, no third-party packages) for recent
runs of `ci.yml` and `trybot.yml`, classifies each builder job into one of:

    pass | fail | infra | running | cancelled | skipped

and merges the result with any previously published `ci-history.json` so the
Chromium-style waterfall retains history beyond GitHub's 90-day retention while
avoiding redundant API calls for unchanged completed runs.
"""

import argparse
import datetime
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

HISTORY_SCHEMA_VERSION = 1

CI_JOB_MAP = {
    "test (windows-latest)": "ci-test-windows",
    "test (ubuntu-latest)": "ci-test-linux",
    "test (macos-latest)": "ci-test-macos",
    "formal (Lean 4)": "ci-formal",
    "bench (windows-latest)": "ci-bench-windows",
    "bench (ubuntu-latest)": "ci-bench-linux",
    "bench (macos-latest)": "ci-bench-macos",
}

TRYBOT_JOB_MAP = {
    "Test on windows-latest": "trybot-windows",
    "Test on ubuntu-latest": "trybot-linux",
    "Test on macos-latest": "trybot-macos",
    "Kani bounded verification on Linux": "trybot-kani",
}

INFRA_ANNOTATION_PATTERNS = [
    re.compile(r"was not acquired by runner", re.I),
    re.compile(r"lost communication with the server", re.I),
    re.compile(r"runner has received a shutdown signal", re.I),
    re.compile(r"error occurred while provisioning", re.I),
    re.compile(r"runner failed to start", re.I),
    re.compile(r"unable to reserve.*runner", re.I),
    re.compile(r"hosted runner.*encountered an error", re.I),
    re.compile(r"the runner was shut down", re.I),
]

INFRA_STEP_EXACT = {
    "Set up job",
    "Complete job",
    "Install libsqlite3 (Linux)",
    "Install SQLite development files",
    "Cache Lean 4 toolchain and build outputs",
    "Install elan and Lean 4 toolchain",
    "Cache Kani toolchain and binaries",
    "Install site generator dependencies",
    "Download results",
    "Upload results",
    "Save test logs",
    "Save Kani log",
    "Deploy to GitHub Pages",
}

INFRA_STEP_PREFIXES = (
    "Run actions/",
    "Post Run actions/",
    "Run dtolnay/rust-toolchain",
    "Post Run dtolnay/rust-toolchain",
    "Install Kani ",
)

REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")


def validate_repo(repo):
    if not REPO_RE.match(repo or ""):
        raise ValueError("invalid --repo {!r}: expected 'owner/name'".format(repo))
    return repo


def validate_https_url(url, label):
    if not url:
        return url
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme != "https" or not parsed.netloc:
        raise ValueError("invalid {} URL {!r}: expected https:// URL".format(label, url))
    return url


def parse_iso_timestamp(value):
    if not value:
        return None
    try:
        if value.endswith("Z"):
            value = value[:-1] + "+00:00"
        return datetime.datetime.fromisoformat(value)
    except ValueError:
        return None


def job_duration_seconds(job):
    start = parse_iso_timestamp(job.get("started_at"))
    end = parse_iso_timestamp(job.get("completed_at"))
    if start is None or end is None:
        return None
    secs = int(round((end - start).total_seconds()))
    return max(secs, 0)


def is_infra_step(step_name):
    if step_name in INFRA_STEP_EXACT:
        return True
    return any(step_name.startswith(prefix) for prefix in INFRA_STEP_PREFIXES)


def match_infra_annotation(annotations):
    """Return a concise infra reason string if any annotation indicates runner/infra failure."""
    ordered = sorted(
        annotations or [],
        key=lambda a: 0 if a.get("annotation_level") == "failure" else 1,
    )
    for ann in ordered:
        msg = (ann.get("message") or "").strip()
        if not msg:
            continue
        for pat in INFRA_ANNOTATION_PATTERNS:
            if pat.search(msg):
                if "not acquired" in msg.lower():
                    return "runner not acquired", msg
                if "lost communication" in msg.lower():
                    return "runner lost connection", msg
                if "shutdown signal" in msg.lower() or "shut down" in msg.lower():
                    return "runner shut down", msg
                return "runner infra error", msg
    return None, None


def classify_job(job, annotations=None):
    """Classify one GitHub Actions job into pass/fail/infra/running/cancelled/skipped."""
    status = job.get("status") or ""
    conclusion = job.get("conclusion") or ""
    runner_name = (job.get("runner_name") or "").strip()
    steps = job.get("steps") or []
    duration_s = job_duration_seconds(job)
    url = job.get("html_url") or ""

    base = {
        "url": url,
        "duration_s": duration_s,
        "runner": runner_name,
        "failed_steps": [],
        "reason": "",
        "detail": "",
    }

    if status != "completed":
        base["state"] = "running"
        base["reason"] = status or "running"
        return base

    if conclusion == "success":
        base["state"] = "pass"
        base["reason"] = "passed"
        return base

    if conclusion in ("skipped", "neutral"):
        base["state"] = "skipped"
        base["reason"] = conclusion
        return base

    if conclusion == "startup_failure":
        short, full = match_infra_annotation(annotations)
        base["state"] = "infra"
        base["reason"] = short or "startup failure"
        base["detail"] = full or "workflow startup failure"
        return base

    infra_short, infra_full = match_infra_annotation(annotations)
    if infra_short:
        base["state"] = "infra"
        base["reason"] = infra_short
        base["detail"] = infra_full
        return base

    failed_steps = [
        s.get("name") or "unknown step"
        for s in steps
        if s.get("conclusion") == "failure"
    ]
    base["failed_steps"] = failed_steps

    # Unacquired hosted runner that timed out waiting (0 steps executed, no runner assigned).
    if not failed_steps and not runner_name and not steps:
        if conclusion in ("failure", "timed_out") or (
            conclusion == "cancelled" and duration_s is not None and duration_s >= 600
        ):
            base["state"] = "infra"
            base["reason"] = "runner not acquired"
            base["detail"] = "job never acquired a runner ({})".format(conclusion)
            return base

    if failed_steps:
        if all(is_infra_step(name) for name in failed_steps):
            base["state"] = "infra"
            base["reason"] = failed_steps[0]
            base["detail"] = "setup/infra step failed: " + ", ".join(failed_steps)
            return base
        base["state"] = "fail"
        base["reason"] = ", ".join(failed_steps)
        base["detail"] = "failed step(s): " + ", ".join(failed_steps)
        return base

    if conclusion == "timed_out":
        # Check if a specific setup/infra step was left incomplete.
        incomplete = [
            s.get("name") or ""
            for s in steps
            if s.get("conclusion") in ("cancelled", "timed_out", None, "")
            and s.get("status") in ("in_progress", "completed")
        ]
        if incomplete and all(is_infra_step(name) for name in incomplete):
            base["state"] = "infra"
            base["reason"] = "setup timed out"
            base["detail"] = "timed out in setup step: " + ", ".join(incomplete)
            return base
        base["state"] = "fail"
        base["reason"] = "timed out"
        base["detail"] = "job timed out"
        return base

    if conclusion == "cancelled":
        base["state"] = "cancelled"
        base["reason"] = "cancelled"
        return base

    if not runner_name or not steps:
        base["state"] = "infra"
        base["reason"] = "runner failure"
        base["detail"] = "job failed without executing steps"
        return base

    base["state"] = "fail"
    base["reason"] = conclusion or "failed"
    return base


class GitHubClient:
    """Minimal stdlib GitHub REST API client."""

    def __init__(self, token="", timeout=20):
        self.token = token
        self.timeout = timeout

    def get_json(self, url):
        headers = {
            "Accept": "application/vnd.github+json",
            "User-Agent": "aydb-ci-waterfall",
            "X-GitHub-Api-Version": "2022-11-28",
        }
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))


def fetch_previous_history(previous_file=None, previous_url="", timeout=15):
    """Best-effort load of an earlier `ci-history.json`."""
    if previous_file:
        try:
            data = json.loads(Path(previous_file).read_text(encoding="utf-8"))
            if isinstance(data, dict) and data.get("schema") == HISTORY_SCHEMA_VERSION:
                return data
        except (OSError, ValueError) as exc:
            print("warning: could not read {}: {}".format(previous_file, exc), file=sys.stderr)
    if previous_url:
        try:
            validate_https_url(previous_url, "--previous-url")
            req = urllib.request.Request(
                previous_url, headers={"User-Agent": "aydb-ci-waterfall"}
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                if isinstance(data, dict) and data.get("schema") == HISTORY_SCHEMA_VERSION:
                    return data
        except (OSError, ValueError, urllib.error.URLError) as exc:
            print(
                "warning: could not fetch previous history from {}: {}".format(
                    previous_url, exc
                ),
                file=sys.stderr,
            )
    return None


def commit_subject(run):
    msg = (run.get("head_commit") or {}).get("message") or ""
    return msg.splitlines()[0].strip() if msg else ""


def can_reuse_cached_run(cached, api_run, current_run_id):
    if not cached:
        return False
    if current_run_id and int(api_run.get("id", 0)) == int(current_run_id):
        return False
    if cached.get("status") != "completed" or api_run.get("status") != "completed":
        return False
    if cached.get("run_attempt") != api_run.get("run_attempt"):
        return False
    if cached.get("updated_at") != api_run.get("updated_at"):
        return False
    jobs = cached.get("jobs") or {}
    return all(j.get("state") != "running" for j in jobs.values())


def fetch_workflow_runs(
    client,
    repo,
    workflow_file,
    job_map,
    limit,
    keep_limit,
    branch=None,
    cached_runs=None,
    current_run_id=None,
):
    """Fetch recent runs for one workflow and merge with `cached_runs`."""
    cached_by_id = {int(r["id"]): r for r in (cached_runs or []) if "id" in r}
    params = {"per_page": str(limit)}
    if branch:
        params["branch"] = branch
    query = urllib.parse.urlencode(params)
    url = "https://api.github.com/repos/{}/actions/workflows/{}/runs?{}".format(
        repo, workflow_file, query
    )
    payload = client.get_json(url)
    api_runs = payload.get("workflow_runs") or []

    # Ensure current run is included even if pagination shifted.
    if current_run_id and not any(int(r.get("id", 0)) == int(current_run_id) for r in api_runs):
        try:
            cur = client.get_json(
                "https://api.github.com/repos/{}/actions/runs/{}".format(repo, current_run_id)
            )
            if cur.get("path", "").endswith("/" + workflow_file) or workflow_file == "ci.yml":
                api_runs.insert(0, cur)
        except (OSError, ValueError, urllib.error.URLError) as exc:
            print("warning: could not fetch current run {}: {}".format(current_run_id, exc), file=sys.stderr)

    merged = dict(cached_by_id)
    for api_run in api_runs:
        run_id = int(api_run["id"])
        cached = cached_by_id.get(run_id)
        if can_reuse_cached_run(cached, api_run, current_run_id):
            merged[run_id] = cached
            continue

        jobs_url = "https://api.github.com/repos/{}/actions/runs/{}/jobs?per_page=100".format(
            repo, run_id
        )
        try:
            jobs_payload = client.get_json(jobs_url)
        except (OSError, ValueError, urllib.error.URLError) as exc:
            print("warning: could not fetch jobs for run {}: {}".format(run_id, exc), file=sys.stderr)
            if cached:
                merged[run_id] = cached
            continue

        jobs_out = {}
        for job in jobs_payload.get("jobs") or []:
            bot_id = job_map.get(job.get("name"))
            if not bot_id:
                continue
            annotations = []
            if job.get("status") == "completed" and job.get("conclusion") not in (
                "success",
                "skipped",
                "neutral",
            ):
                ann_url = "https://api.github.com/repos/{}/check-runs/{}/annotations".format(
                    repo, job["id"]
                )
                try:
                    annotations = client.get_json(ann_url)
                except (OSError, ValueError, urllib.error.URLError) as exc:
                    print(
                        "warning: could not fetch annotations for job {}: {}".format(
                            job["id"], exc
                        ),
                        file=sys.stderr,
                    )
            jobs_out[bot_id] = classify_job(job, annotations)

        merged[run_id] = {
            "id": run_id,
            "run_number": api_run.get("run_number"),
            "run_attempt": api_run.get("run_attempt", 1),
            "sha": api_run.get("head_sha") or "",
            "commit_title": commit_subject(api_run),
            "event": api_run.get("event") or "",
            "status": api_run.get("status") or "",
            "conclusion": api_run.get("conclusion") or "",
            "created_at": api_run.get("created_at") or "",
            "updated_at": api_run.get("updated_at") or "",
            "url": api_run.get("html_url") or "",
            "jobs": jobs_out,
        }

    ordered = sorted(
        merged.values(),
        key=lambda r: (r.get("created_at") or "", int(r.get("id", 0))),
        reverse=True,
    )
    return ordered[:keep_limit]


def collect_history(
    client,
    repo,
    branch="main",
    ci_limit=30,
    trybot_limit=15,
    keep_ci=60,
    keep_trybot=30,
    previous=None,
    current_run_id=None,
):
    prev_ci = (previous or {}).get("ci_runs") or []
    prev_trybot = (previous or {}).get("trybot_runs") or []
    ci_runs = fetch_workflow_runs(
        client,
        repo,
        "ci.yml",
        CI_JOB_MAP,
        limit=ci_limit,
        keep_limit=keep_ci,
        branch=branch,
        cached_runs=prev_ci,
        current_run_id=current_run_id,
    )
    trybot_runs = fetch_workflow_runs(
        client,
        repo,
        "trybot.yml",
        TRYBOT_JOB_MAP,
        limit=trybot_limit,
        keep_limit=keep_trybot,
        branch=None,
        cached_runs=prev_trybot,
        current_run_id=None,
    )
    now = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {
        "schema": HISTORY_SCHEMA_VERSION,
        "repo": repo,
        "branch": branch,
        "generated_at": now,
        "ci_runs": ci_runs,
        "trybot_runs": trybot_runs,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--repo", required=True, help="GitHub repo (owner/name)")
    parser.add_argument("--out", required=True, type=Path, help="output JSON path")
    parser.add_argument("--branch", default="main", help="branch for ci.yml runs")
    parser.add_argument("--ci-limit", type=int, default=30)
    parser.add_argument("--trybot-limit", type=int, default=15)
    parser.add_argument("--keep-ci", type=int, default=60)
    parser.add_argument("--keep-trybot", type=int, default=30)
    parser.add_argument("--previous-url", default="", help="URL of previously published ci-history.json")
    parser.add_argument("--previous-file", default="", help="local path to earlier ci-history.json")
    parser.add_argument("--current-run-id", default="", help="current GITHUB_RUN_ID to force refresh")
    parser.add_argument("--token-env", default="GITHUB_TOKEN", help="env var holding GitHub token")
    args = parser.parse_args(argv)

    repo = validate_repo(args.repo)
    token = os.environ.get(args.token_env, "") if args.token_env else ""
    current_run_id = int(args.current_run_id) if args.current_run_id else None
    previous = fetch_previous_history(
        previous_file=args.previous_file or None,
        previous_url=args.previous_url,
    )
    client = GitHubClient(token=token)
    history = collect_history(
        client,
        repo,
        branch=args.branch,
        ci_limit=args.ci_limit,
        trybot_limit=args.trybot_limit,
        keep_ci=args.keep_ci,
        keep_trybot=args.keep_trybot,
        previous=previous,
        current_run_id=current_run_id,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(
        json.dumps(history, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(
        "wrote {} ({} CI runs, {} Trybot runs)".format(
            args.out, len(history["ci_runs"]), len(history["trybot_runs"])
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
