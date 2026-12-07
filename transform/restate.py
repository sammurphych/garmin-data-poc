"""Recomputes the marts after the weekly true-up (the true_up DAG), which can change data older than the
models' 3-day lookback: an edited or deleted activity, an older day Garmin corrected, a deleted weigh-in.

    uv run python transform/restate.py

The activity models are keyed by activity (INCREMENTAL_BY_UNIQUE_KEY), which SQLMesh can only restate in full,
so they're rebuilt from scratch; that's also what removes deleted activities from them. The daily model is
restated for the true-up's window. Everything downstream is restated with them.

It refuses to run if this checkout's models differ from prod's, because a plan would then also apply them;
CI deploys model changes, and the server catches up within minutes (airflow/server/deploy.sh).
"""

from __future__ import annotations

import sys
from datetime import date, timedelta
from pathlib import Path

from sqlmesh import Context

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ingest.garmin_source import TRUE_UP_DAYS  # noqa: E402

MODELS = [
    "intermediate.int_activities_classified",
    "training.fct_activities",
    "training.fct_activity_km_splits",
    "training.fct_best_efforts",
    "training.fct_activity_segments",
    "wellness.fct_daily_health",
]

if __name__ == "__main__":
    context = Context(paths=str(Path(__file__).resolve().parent))
    start = (date.today() - timedelta(days=TRUE_UP_DAYS)).isoformat()
    plan = context.plan_builder("prod", restate_models=MODELS, start=start, skip_tests=True).build()
    if plan.context_diff.has_changes:
        sys.exit("This checkout's models differ from prod's, so a plan would apply them too. Not restating; "
                 "the next deploy brings the checkout up to date.")
    print("Restating:", ", ".join(sorted(s.name for s in plan.restatements)))
    context.apply(plan)
