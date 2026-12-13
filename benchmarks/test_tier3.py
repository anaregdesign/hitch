import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import tier3_driver as driver
import tier3_rto as rto


def plan(*groups):
    return {
        "groups": [
            {"group_id": g, "placed_stores": [1, 2, 3], "eligible_stores": [1, 2, 3]}
            for g in groups
        ],
        "joint_leaders_balanced": True,
    }


def sample(lag=0, installs=1):
    return {"apply_lag": lag, "groups_without_leader": 0, "install_count_data": installs}


def window(profile, mode):
    return {
        "profile": profile, "path": "direct", "requested_duration_ms": 1000,
        "offered": 3, "attempted": 3, "skipped_busy": 0, "skipped_late": 0,
        "operations": {f"scaleout_write_{mode}": {
            "offered": 3, "attempted": 3, "successful": 1,
            "outcomes": {"ok": 1, "unknown_commit": 1, "unavailable": 1},
        }},
        "successful_latency_ms": {"p50": 1, "p95": 2, "p99": 3},
    }


class CatchupTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.arm = self.root / "catchup_snapshot_0ms_direct"
        self.arm.mkdir()
        self.windows = [
            window("scaleout-write-1pc", "1pc"), window("scaleout-mixed-80r-20w", "2pc"),
        ]
        self.verification = {
            "intact_ordered_scan": True, "seeded_docs_expected": 2560, "seeded_docs_verified": 2560,
            "partial_2pc_commits": 0,
            "acked_1pc_total": 1, "acked_1pc_verified": 1, "lost_acked_1pc": 0,
            "acked_2pc_total": 1, "acked_2pc_verified": 1, "lost_acked_2pc": 0,
        }

    def test_scrape_distinguishes_zero_events_from_missing_metrics(self):
        gauges = "hitch_store_raft_max_apply_lag_entries 0\nhitch_store_raft_groups_without_leader 0\n"
        with mock.patch.object(driver, "http_text", side_effect=[gauges, "", gauges, OSError()]):
            self.assertEqual(driver.get_snapshot_transfers(None, 1)["install_count_data"], 0)
            with self.assertRaises(KeyError):
                driver.get_snapshot_transfers(None, 1)
            self.assertIsNone(driver.get_checkpoint_captures(None, [1, 2]))

    def test_rejects_lag_missing_groups_and_ineligible_voters_even_when_balanced(self):
        for metrics in [{}, sample(-1), sample(8), dict(sample(), groups_without_leader=1)]:
            self.assertFalse(driver.caught_up(metrics, plan(1, 2), 3, [1, 2]))
        self.assertFalse(driver.caught_up(sample(), plan(1), 3, [1, 2]))
        self.assertFalse(driver.caught_up(sample(), plan(), 3, []))
        ineligible = plan(1, 2)
        ineligible["groups"][1]["eligible_stores"] = [1, 2]
        self.assertFalse(driver.caught_up(sample(), ineligible, 3, [1, 2]))

    def test_incomplete_inspections_are_skipped_even_with_eligible_stores(self):
        incomplete = dict(plan(1, 2), reason="incomplete_inspection")
        self.assertFalse(driver.caught_up(sample(), incomplete, 3, [1, 2]))
        with mock.patch.object(driver, "http_json", side_effect=[(200, incomplete), (200, plan(1, 2))]):
            self.assertEqual(driver.catchup_plan(None, [1, 2]), plan(1, 2))

    def collect(self, *polls, plans=None):
        now = 0
        responses = iter((sample(installs=5), *polls))

        def observe(*_):
            nonlocal now
            now += 0.1
            return next(responses)

        def get_plan(*_):
            nonlocal now
            now += 0.2
            return next(plans) if plans else plan(1, 2)

        args = driver.build_parser().parse_args([
            "sidecar-catchup", "--results", str(self.arm), "--wait-for-checkpoint",
            "--warmup-seconds", "0", "--max-outage-seconds", "0",
        ])
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(driver, "get_snapshot_transfers", observe), \
                mock.patch.object(driver, "get_checkpoint_captures", return_value=None), \
                mock.patch.object(driver, "catchup_plan", get_plan), \
                mock.patch.object(driver, "find_compose_container", return_value="store-3"), \
                mock.patch.object(driver, "make_operator_ssl"), \
                mock.patch.object(driver, "http_text", return_value=""), \
                mock.patch.object(driver, "http_json", return_value=(200, {})), \
                mock.patch.object(driver.subprocess, "run"), \
                mock.patch.object(driver.time, "sleep"), \
                mock.patch.object(driver.time, "monotonic", lambda: now):
            self.assertEqual(driver.cmd_sidecar_catchup(args), 0)
        return json.loads((self.arm / "catchup-rto.json").read_text())

    def test_times_follow_completed_observations_and_new_process_counters(self):
        result = self.collect(sample(lag=2), sample())
        self.assertEqual(result["rto_process_metrics_ready_ms"], 100)
        self.assertEqual(result["rto_caught_up_zero_lag_ms"], 600)
        self.assertEqual(result["data_snapshot_installs_since_restart"], 1)
        self.assertIsNone(result["leader_data_checkpoints_during_outage"])
        for changed in [
            {"rto_balanced_leaders_ms": None}, {"rto_caught_up_zero_lag_ms": 50},
            {"rto_balanced_leaders_ms": 120001}, {"mode": "log_tail"},
        ]:
            with self.assertRaises(ValueError):
                driver.validate_catchup(dict(result, **changed), "snapshot")
        with self.assertRaises(ValueError):
            self.collect(sample(installs=0))

    def test_balanced_sample_requires_fresh_eligibility_and_consistent_metrics(self):
        pending = dict(plan(1, 2), joint_leaders_balanced=False)
        result = self.collect(sample(), sample(), plans=iter([plan(1, 2), pending, plan(1, 2)]))
        self.assertEqual(result["catchup_sample"]["plan"], pending)
        self.assertEqual(result["balanced_sample"]["plan"], plan(1, 2))
        self.assertLess(result["rto_caught_up_zero_lag_ms"], result["rto_balanced_leaders_ms"])
        for bad in [None, {"plan": pending, "metrics": sample()},
                    {"plan": dict(plan(1, 2), joint_leaders_balanced=1), "metrics": sample()},
                    {"plan": plan(1), "metrics": sample()},
                    {"plan": plan(1, 2), "metrics": sample(lag=1)},
                    {"plan": plan(1, 2), "metrics": sample(installs=2)}]:
            with self.assertRaises(ValueError):
                driver.validate_catchup(dict(result, balanced_sample=bad), "snapshot")

    def test_receipts_fail_closed(self):
        for changed in [
            {"intact_ordered_scan": False}, {"partial_2pc_commits": 1}, {"seeded_docs_verified": 0},
            {"acked_1pc_total": 2}, {"acked_2pc_verified": 0}, {"lost_acked_1pc": 1},
        ]:
            with self.assertRaises(ValueError):
                rto.verified_receipts(self.windows, dict(self.verification, **changed))
        with self.assertRaises(ValueError):
            rto.verified_receipts(self.windows, None)

    def test_report_retains_unknown_outcomes_and_missing_values(self):
        self.collect(sample())
        (self.arm / "crud-summary.json").write_text(json.dumps({
            "scaleout_verification": self.verification,
            "windows": [{"profile": self.windows[1]["profile"]}],
        }))
        (self.arm / "invalid-windows.json").write_text(json.dumps([{
            "profile": self.windows[0]["profile"], "error": "missing Store 3 scrape",
        }]))
        self.windows[0].pop("successful_latency_ms")
        log = self.arm / "workloads.log"
        log.write_text("".join("HITCH_WORKLOAD_WINDOW " + json.dumps(w) + "\n" for w in self.windows))
        report = self.root / "report"
        args = argparse.Namespace(work_dir=self.root, dest_dir=report)
        with mock.patch("builtins.print"):
            self.assertEqual(rto.cmd_summarize_rto(args), 0)
        summary = json.loads((report / "rto-summary.json").read_text())
        first = summary["catchup_rto_runs"][0]["first_window"]
        self.assertEqual((first["unknown"], first["busy"], first["acks"]), (1, 1, 1))
        self.assertIsNone(first["p99_ms"])
        md = (report / "rto-summary.md").read_text()
        self.assertIn("n/a / n/a / n/a", md)
        self.assertIn(" | 1/2 | ", md)
        log.write_text(log.read_text().splitlines()[0])
        with self.assertRaises(ValueError):
            rto.cmd_summarize_rto(args)


class Tier3CommandTest(unittest.TestCase):
    def test_backup_rejects_nonempty_directory_before_running_commands(self):
        with tempfile.TemporaryDirectory() as directory:
            existing = Path(directory) / "hitch-workload"
            existing.write_text("keep")
            with mock.patch.object(rto.subprocess, "check_output") as command, self.assertRaises(ValueError):
                rto.cmd_backup_restore_rto(argparse.Namespace(out_dir=directory, regime="0ms"))
            command.assert_not_called()
            self.assertEqual(existing.read_text(), "keep")

    def test_post_restore_requires_active_windows_and_counts_all_non_acks(self):
        profiles = rto.POST_RESTORE_PROFILES
        windows = []
        for profile in profiles.split(","):
            raw = window(profile, "1pc")
            raw["operations"]["scaleout_write_1pc"]["outcomes"] = {"ok": 1, "transaction_conflict": 2}
            windows.append(rto.extract_raw_window_stats(raw))
        self.assertEqual(rto.validate_active_windows(windows, "direct", profiles), 8)
        for bad in [[], windows[:-1], windows[1:] + windows[-1:],
                    [dict(windows[0], attempted=0, acks=0)] + windows[1:],
                    [dict(windows[0], path="gateway")] + windows[1:]]:
            with self.assertRaises(ValueError):
                rto.validate_active_windows(bad, "direct", profiles)

    def test_cleanup_requires_matching_project_and_successful_removal(self):
        with tempfile.TemporaryDirectory(prefix="tier3 'test ") as directory:
            cut = Path(directory)
            project = "hitch-store-0123456789abcdef"
            volume = f"{project}_backup-data"
            pki = cut / "hitch-store-123"
            unrelated = cut / "hitch-store-other"
            pki.mkdir()
            unrelated.mkdir()
            (cut / "backup_volume.txt").write_text(volume)
            docker = cut / "docker"
            docker.write_text("#!/bin/sh\nexit 3\n")
            docker.chmod(0o755)
            cmd = ["bash", str(Path(__file__).with_name("run-tier3.sh")), "cleanup-preseed", directory]

            def cleanup():
                env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"])
                return subprocess.run(cmd, env=env, capture_output=True).returncode

            self.assertEqual(cleanup(), 2)

            def fixture(path):
                escaped = str(path.resolve()).replace("'", "\\'")
                return f"COMPOSE_PROJECT_NAME={project}\nHITCH_COMPOSE_PKI_DIR='{escaped}'\n"

            (unrelated / ".env").write_text(fixture(unrelated))
            (pki / ".env").write_text(fixture(unrelated))
            self.assertEqual(cleanup(), 2)
            (pki / ".env").unlink()
            (cut / "copied.env").write_text(fixture(pki))
            (pki / ".env").symlink_to(cut / "copied.env")
            self.assertEqual(cleanup(), 2)
            (pki / ".env").unlink()
            (pki / ".env").write_text(fixture(pki))
            self.assertEqual(cleanup(), 3)
            self.assertTrue(pki.exists())
            docker.write_text(f'#!/bin/sh\ntest "$*" = "volume rm {volume}"\n')
            self.assertEqual(cleanup(), 0)
            self.assertFalse(pki.exists())
            self.assertTrue(unrelated.exists())
