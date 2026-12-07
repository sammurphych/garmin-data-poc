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
from sqlmesh.core.config import Config, GatewayConfig, LinterConfig, ModelDefaultsConfig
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
)
