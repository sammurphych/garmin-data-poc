"""SQLMesh config. Gateway is chosen by WAREHOUSE (local | motherduck), same as dlt.

Both the local file and the MotherDuck db are named `health`, so models
resolve the same catalog either way.

The motherduck gateway keeps SQLMesh state in Postgres when SQLMESH_STATE_DB_URL
is set (e.g. a Neon connection string), and in MotherDuck otherwise.
"""

import os
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

from dotenv import load_dotenv
from sqlmesh.core.config import CategorizerConfig, Config, GatewayConfig, LinterConfig, ModelDefaultsConfig
from sqlmesh.integrations.github.cicd.config import GithubCICDBotConfig
from sqlmesh.core.config.connection import (
    DuckDBConnectionConfig,
    MotherDuckConnectionConfig,
    PostgresConnectionConfig,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")


def postgres_from_url(url: str) -> PostgresConnectionConfig:
    """postgresql://user:password@host[:port]/database?sslmode=require"""
    u = urlparse(url)
    return PostgresConnectionConfig(
        host=u.hostname,
        port=u.port or 5432,
        user=unquote(u.username or ""),
        password=unquote(u.password or ""),
        database=u.path.lstrip("/"),
        sslmode=parse_qs(u.query).get("sslmode", ["require"])[0],
    )


# Two databases: raw (what the sources sent, loaded by ingest/load_raw.py) and health (what SQLMesh builds).
# On both gateways health comes first, so it's the default database; locally they're two files.
gateways = {
    "local": GatewayConfig(connection=DuckDBConnectionConfig(catalogs={
        "health": str(REPO_ROOT / "health.duckdb"),
        "raw": str(REPO_ROOT / "raw.duckdb"),
    })),
}
if os.getenv("MOTHERDUCK_TOKEN"):
    state_url = os.getenv("SQLMESH_STATE_DB_URL")
    gateways["motherduck"] = GatewayConfig(
        # catalogs rather than database: with database alone SQLMesh attaches only that one MotherDuck database.
        connection=MotherDuckConnectionConfig(
            catalogs={
                os.getenv("MOTHERDUCK_DATABASE", "health"): f"md:{os.getenv('MOTHERDUCK_DATABASE', 'health')}",
                "raw": "md:raw",
            },
            token=os.environ["MOTHERDUCK_TOKEN"],
        ),
        state_connection=postgres_from_url(state_url) if state_url else None,
    )

config = Config(
    gateways=gateways,
    default_gateway=os.getenv("WAREHOUSE", "local"),
    # allow_partials lets `sqlmesh run --ignore-cron` process today so far, so an activity or weigh-in shows up
    # in the marts within the hour rather than after midnight; each such run redoes today. A plain `sqlmesh run`
    # still only processes finished days.
    # @km_per_mile in a model. Every distance and pace in miles is converted with it.
    variables={"km_per_mile": 1.609344},
    model_defaults=ModelDefaultsConfig(
        dialect="duckdb", start=os.getenv("GARMIN_START_DATE", "2009-12-01"), allow_partials=True,
    ),
    # Runs on every `sqlmesh plan` (errors stop it) and on its own with `sqlmesh lint`.
    # Unit tests aren't required: the audits on each model check the data instead.
    linter=LinterConfig(
        enabled=True,
        rules=[
            "ambiguousorinvalidcolumn",
            "invalidselectstarexpansion",
            "noambiguousprojections",
            "nomissingexternalmodels",
            "noselectstar",
        ],
        warn_rules=["nomissingaudits"],
    ),
    # The GitHub Actions bot (.github/workflows/ci.yml). On a pull request it lints, runs the unit tests, builds
    # the changed models and everything downstream of them in the environment pr_<number> (reusing prod's
    # tables for the rest), and posts the prod plan it would make. It doesn't deploy: the workflow runs
    # `sqlmesh plan` on main after the merge, which reuses what the PR built. pr_include_unmodified puts every
    # model in the PR environment, so Cube and the dashboards can be checked against it.
    # skip_pr_backfill=False builds the changed models' data (the bot's default only creates empty tables), and
    # changes are categorized as breaking or not the same way `sqlmesh plan` does it.
    cicd_bot=GithubCICDBotConfig(
        prod_branch_name="main", pr_environment_name="pr", pr_include_unmodified=True,
        skip_pr_backfill=False, auto_categorize_changes=CategorizerConfig(),
    ),
)
