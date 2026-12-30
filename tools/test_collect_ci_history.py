#!/usr/bin/env python3
"""Stdlib-only unit tests for tools/collect_ci_history.py."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import collect_ci_history as collector


class FakeGitHubClient:
    def __init__(self, responses):
        self.responses = responses
        self.requested = []

    def get_json(self, url):
        self.requested.append(url)
        if url not in self.responses:
            raise AssertionError(f"unexpected URL requested: {url}")
        return self.responses[url]


class TestCollectCiHistory(unittest.TestCase):
    def test_validate_repo_and_url(self):
        self.assertEqual(collector.validate_repo("toyoshim-i/aydb"), "toyoshim-i/aydb")
        for bad in ["", "just-one", "a/b/c", "../etc/passwd", "a/b?x=1"]:
            with self.assertRaises(ValueError):
                collector.validate_repo(bad)
        self.assertEqual(
            collector.validate_https_url("https://toyoshim-i.github.io/aydb/ci-history.json", "prev"),
            "https://toyoshim-i.github.io/aydb/ci-history.json",
        )
        for bad in ["http://example.com/a.json", "file:///tmp/a.json", "javascript:alert(1)"]:
            with self.assertRaises(ValueError):
                collector.validate_https_url(bad, "prev")

    def test_classify_job_pass_and_code_failures(self):
        ok_job = {
            "status": "completed",
            "conclusion": "success",
            "runner_name": "GitHub Actions 1",
            "started_at": "2026-12-30T09:00:00Z",
            "completed_at": "2026-12-30T09:03:11Z",
            "html_url": "https://github.com/org/repo/actions/runs/1/job/10",
            "steps": [{"name": "Tests", "conclusion": "success"}],
        }
        res_ok = collector.classify_job(ok_job)
        self.assertEqual(res_ok["state"], "pass")
        self.assertEqual(res_ok["duration_s"], 191)

        clippy_fail = {
            "status": "completed",
            "conclusion": "failure",
            "runner_name": "GitHub Actions 2",
            "started_at": "2026-12-30T09:00:00Z",
            "completed_at": "2026-12-30T09:01:00Z",
            "steps": [
                {"name": "Set up job", "conclusion": "success"},
                {"name": "Clippy", "conclusion": "failure"},
            ],
        }
        res_fail = collector.classify_job(clippy_fail)
        self.assertEqual(res_fail["state"], "fail")
        self.assertEqual(res_fail["reason"], "Clippy")

        # Unknown step failures must fail closed to "fail", never "infra".
        unknown_fail = {
            "status": "completed",
            "conclusion": "failure",
            "runner_name": "GitHub Actions 3",
            "steps": [{"name": "Custom verification step", "conclusion": "failure"}],
        }
        self.assertEqual(collector.classify_job(unknown_fail)["state"], "fail")

        # Mixed infra + code step failure must still classify as "fail".
        mixed_fail = {
            "status": "completed",
            "conclusion": "failure",
            "runner_name": "GitHub Actions 3",
            "steps": [
                {"name": "Tests", "conclusion": "failure"},
                {"name": "Upload results", "conclusion": "failure"},
            ],
        }
        self.assertEqual(collector.classify_job(mixed_fail)["state"], "fail")

    def test_classify_job_infra_failures(self):
        # 1. Hosted macOS runner not acquired (real GitHub Actions shape).
        macos_unacquired = {
            "status": "completed",
            "conclusion": "cancelled",
            "runner_name": "",
            "started_at": "2026-12-30T09:08:49Z",
            "completed_at": "2026-12-30T09:23:49Z",
            "steps": [],
        }
        anns = [
            {
                "annotation_level": "failure",
                "message": "The job was not acquired by Runner of type hosted even after multiple attempts",
            }
        ]
        res_ann = collector.classify_job(macos_unacquired, anns)
        self.assertEqual(res_ann["state"], "infra")
        self.assertEqual(res_ann["reason"], "runner not acquired")
        self.assertEqual(res_ann["duration_s"], 900)

        # Even if annotations API failed, 0 steps + empty runner + >=10m wait classifies as infra.
        res_no_ann = collector.classify_job(macos_unacquired, [])
        self.assertEqual(res_no_ann["state"], "infra")
        self.assertEqual(res_no_ann["reason"], "runner not acquired")

        # 2. Quick manual cancellation (15s, no infra annotation) stays "cancelled", not "infra".
        manual_cancel = {
            "status": "completed",
            "conclusion": "cancelled",
            "runner_name": "",
            "started_at": "2026-12-30T09:08:49Z",
            "completed_at": "2026-12-30T09:09:04Z",
            "steps": [],
        }
        self.assertEqual(collector.classify_job(manual_cancel, [])["state"], "cancelled")

        # 3. Provisioning / setup step failure classifies as infra.
        apt_fail = {
            "status": "completed",
            "conclusion": "failure",
            "runner_name": "GitHub Actions 9",
            "steps": [
                {"name": "Set up job", "conclusion": "success"},
                {"name": "Install libsqlite3 (Linux)", "conclusion": "failure"},
            ],
        }
        res_apt = collector.classify_job(apt_fail)
        self.assertEqual(res_apt["state"], "infra")
        self.assertEqual(res_apt["reason"], "Install libsqlite3 (Linux)")

        # 4. In-progress and skipped jobs.
        self.assertEqual(collector.classify_job({"status": "in_progress"})["state"], "running")
        self.assertEqual(
            collector.classify_job({"status": "completed", "conclusion": "skipped"})["state"],
            "skipped",
        )

    def test_collect_history_caches_unchanged_runs_and_refreshes_reruns(self):
        repo = "org/repo"
        ci_runs_url = f"https://api.github.com/repos/{repo}/actions/workflows/ci.yml/runs?per_page=10&branch=main"
        tb_runs_url = f"https://api.github.com/repos/{repo}/actions/workflows/trybot.yml/runs?per_page=5"
        # Run 201 unchanged (cached); Run 202 had run_attempt bumped from 1 -> 2 (must refresh!).
        responses = {
            ci_runs_url: {
                "workflow_runs": [
                    {
                        "id": 202,
                        "run_number": 22,
                        "run_attempt": 2,
                        "head_sha": "bbbbbbb1234567",
                        "head_commit": {"message": "fix: macos\n\ndetails"},
                        "event": "push",
                        "status": "completed",
                        "conclusion": "success",
                        "created_at": "2026-12-30T10:00:00Z",
                        "updated_at": "2026-12-30T10:15:00Z",
                        "html_url": "https://github.com/org/repo/actions/runs/202",
                    },
                    {
                        "id": 201,
                        "run_number": 21,
                        "run_attempt": 1,
                        "head_sha": "aaaaaaa1234567",
                        "head_commit": {"message": "old commit"},
                        "event": "push",
                        "status": "completed",
                        "conclusion": "success",
                        "created_at": "2026-12-29T10:00:00Z",
                        "updated_at": "2026-12-29T10:10:00Z",
                        "html_url": "https://github.com/org/repo/actions/runs/201",
                    },
                ]
            },
            f"https://api.github.com/repos/{repo}/actions/runs/202/jobs?per_page=100": {
                "jobs": [
                    {
                        "id": 9001,
                        "name": "test (macos-latest)",
                        "status": "completed",
                        "conclusion": "success",
                        "runner_name": "mac-1",
                        "started_at": "2026-12-30T10:00:00Z",
                        "completed_at": "2026-12-30T10:04:00Z",
                        "html_url": "https://github.com/org/repo/actions/runs/202/job/9001",
                        "steps": [{"name": "Tests", "conclusion": "success"}],
                    }
                ]
            },
            tb_runs_url: {"workflow_runs": []},
        }
        previous = {
            "schema": collector.HISTORY_SCHEMA_VERSION,
            "ci_runs": [
                {
                    "id": 202,
                    "run_number": 22,
                    "run_attempt": 1,
                    "status": "completed",
                    "updated_at": "2026-12-30T10:05:00Z",
                    "created_at": "2026-12-30T10:00:00Z",
                    "jobs": {"ci-test-macos": {"state": "infra"}},
                },
                {
                    "id": 201,
                    "run_number": 21,
                    "run_attempt": 1,
                    "status": "completed",
                    "updated_at": "2026-12-29T10:10:00Z",
                    "created_at": "2026-12-29T10:00:00Z",
                    "jobs": {"ci-test-windows": {"state": "pass"}},
                },
                {
                    "id": 150,
                    "run_number": 10,
                    "run_attempt": 1,
                    "status": "completed",
                    "updated_at": "2026-09-01T10:00:00Z",
                    "created_at": "2026-09-01T10:00:00Z",
                    "jobs": {"ci-test-windows": {"state": "pass"}},
                },
            ],
            "trybot_runs": [],
        }
        client = FakeGitHubClient(responses)
        history = collector.collect_history(
            client, repo, ci_limit=10, trybot_limit=5, keep_ci=60, previous=previous
        )
        # Run 201 was NOT re-fetched; Run 202 WAS refreshed; Run 150 (>90 days) was preserved!
        self.assertNotIn(
            f"https://api.github.com/repos/{repo}/actions/runs/201/jobs?per_page=100",
            client.requested,
        )
        self.assertEqual([r["id"] for r in history["ci_runs"]], [202, 201, 150])
        self.assertEqual(history["ci_runs"][0]["jobs"]["ci-test-macos"]["state"], "pass")
        self.assertEqual(history["ci_runs"][0]["commit_title"], "fix: macos")


if __name__ == "__main__":
    unittest.main()
