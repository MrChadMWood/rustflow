"""Exercise the installed civil schedules, backfill and daily capture.

Each prefix selector must run every case it names, including the daily
catch-up, weekly, monthly and hourly cases the gate no longer runs again
as separate installed-timer checks.
"""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from local_preview import ROOT, require
from ordinary_retry import install_sqlite_venv


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    wheel = args.wheel.resolve(strict=True)
    require(wheel.is_file() and wheel.suffix == ".whl", "expected a stock wheel file")
    with tempfile.TemporaryDirectory(prefix="rf-daily-schedule-") as directory:
        flow, _ = install_sqlite_venv(Path(directory), wheel)
        env = {**os.environ, "RF_M405_INSTALLED_FLOW": str(flow)}
        cargo = [
            "cargo", "test", "--offline", "--locked", "-j", "2",
            "-p", "flow-cli", "--test", "schedule_operator",
        ]
        for selector, expected in (
            (
                "wheel_installed_ordinary_daily",
                (
                    "wheel_installed_ordinary_daily_catchup_preserves_request_order_and_holds",
                    "wheel_installed_ordinary_daily_evaluation_only_replays_and_launches",
                    "wheel_installed_ordinary_daily_sparse_backfill_keeps_civil_gap_and_fold",
                    "wheel_installed_ordinary_daily_sparse_backfill_reopens_exact_members",
                    "wheel_installed_ordinary_daily_sparse_backfill_skip_replays_and_drains",
                    "wheel_installed_ordinary_daily_sparse_backfill_skip_competes_with_launch",
                    "wheel_installed_ordinary_daily_backfill_cancel_competes_with_launch",
                    "wheel_installed_ordinary_daily_backfill_cancel_rolls_back_conflicts_and_replays",
                    "wheel_installed_ordinary_daily_pending_recovers_selectors_after_reply_loss",
                    "wheel_installed_ordinary_daily_skip_competes_with_admission",
                    "wheel_installed_ordinary_daily_skip_preserves_original_and_drains",
                ),
            ),
            (
                "wheel_installed_ordinary_weekly",
                (
                    "wheel_installed_ordinary_weekly_retains_only_its_weekday_and_drains_in_order",
                    "wheel_installed_ordinary_weekly_proves_gap_fold_and_cutoff",
                ),
            ),
            (
                "wheel_installed_ordinary_monthly",
                (
                    "wheel_installed_ordinary_monthly_uses_real_dates_and_replays_original_dispositions",
                    "wheel_installed_ordinary_monthly_proves_gap_fold_and_cutoff",
                    "wheel_installed_ordinary_monthly_drains_a_multi_month_registration",
                ),
            ),
            (
                "wheel_installed_ordinary_hourly",
                (
                    "wheel_installed_ordinary_hourly_drains_original_pinned_occurrences",
                    "wheel_installed_ordinary_hourly_refuses_dst_calendar_before_acceptance",
                    "wheel_installed_ordinary_hourly_civil_gap_tie_restarts_and_drains_original_queue",
                    "wheel_installed_ordinary_hourly_civil_fold_retains_only_the_first_instant",
                    "wheel_installed_ordinary_hourly_civil_backfill_cancel_preserves_unselected_hour",
                ),
            ),
            (
                "wheel_installed_public_schedule_batch_then_empty",
                ("wheel_installed_public_schedule_batch_then_empty",),
            ),
            (
                "wheel_installed_schedule_backfill_",
                (
                    "wheel_installed_schedule_backfill_batch_then_empty",
                    "wheel_installed_schedule_backfill_capture_cancel_and_restore",
                ),
            ),
        ):
            result = subprocess.run(
                [*cargo, selector, "--", "--ignored"],
                cwd=ROOT,
                env=env,
                stdout=subprocess.PIPE,
                text=True,
                check=False,
            )
            print(result.stdout, end="", flush=True)
            result.check_returncode()
            for name in expected:
                require(f"::{name} ... ok" in result.stdout, f"fixture did not pass: {name}")


if __name__ == "__main__":
    main()
