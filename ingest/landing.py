"""The landing zone: where dlt writes each load's raw files before they're appended to the raw database.

With LANDING_BUCKET set it's that Oracle Object Storage bucket, through Oracle's S3-compatible API
(infra/oracle/storage.tf). Without it, it's the gitignored landing/ folder in the repo, for working offline
with the local warehouse.

Layout, per source:
    <source>/<table>/<YYYY>/<MM>/<DD>/<load_id>.<file_id>.parquet   a load's rows, written by dlt
    <source>/<table>/backfill/raw_<table>.parquet                    the merged raw tables, at cutover
    <source>/_dlt_loads/<source>__<load_id>.jsonl                    written by dlt when a load completes
    <source>/_dlt_pipeline_state/, _dlt_version/, init               dlt's own bookkeeping

Files are never deleted: the pipeline's key may list, read and write, and the bucket keeps every version.
"""

from __future__ import annotations

import os
from pathlib import Path

import dlt

REPO_ROOT = Path(__file__).resolve().parents[1]
LOCAL_DIR = REPO_ROOT / "landing"
LAYOUT = "{table_name}/{YYYY}/{MM}/{DD}/{load_id}.{file_id}.{ext}"
SECRET_NAME = "health_landing"


def in_bucket() -> bool:
    return bool(os.getenv("LANDING_BUCKET"))


def url() -> str:
    return f"s3://{os.environ['LANDING_BUCKET']}" if in_bucket() else LOCAL_DIR.as_uri()


def duckdb_url() -> str:
    """The landing zone's root as DuckDB's file functions (glob, read_parquet) take it."""
    return url() if in_bucket() else str(LOCAL_DIR)


def pipeline_name(source: str) -> str:
    # Its own name, so its state (how far each resource has loaded) is separate from the old
    # <source>_motherduck pipelines. dlt keeps the state in the landing zone too, so any machine carries on.
    return f"{source}_landing" if in_bucket() else f"{source}_landing_local"


def destination():
    if not in_bucket():
        return dlt.destinations.filesystem(bucket_url=url(), layout=LAYOUT)
    return dlt.destinations.filesystem(bucket_url=url(), layout=LAYOUT, credentials={
        "aws_access_key_id": os.environ["LANDING_ACCESS_KEY_ID"],
        "aws_secret_access_key": os.environ["LANDING_SECRET_ACCESS_KEY"],
        "endpoint_url": f"https://{os.environ['LANDING_S3_ENDPOINT']}",
        "region_name": os.environ["LANDING_S3_REGION"],
    })


def filesystem():
    """An fsspec filesystem for the landing zone, with the same client dlt writes with (s3fs). DuckDB reads the
    bucket but doesn't write to it: its multipart uploads fail against Oracle's S3 API."""
    import fsspec

    if not in_bucket():
        return fsspec.filesystem("file")
    return fsspec.filesystem("s3", key=os.environ["LANDING_ACCESS_KEY_ID"],
                             secret=os.environ["LANDING_SECRET_ACCESS_KEY"],
                             client_kwargs={"endpoint_url": f"https://{os.environ['LANDING_S3_ENDPOINT']}",
                                            "region_name": os.environ["LANDING_S3_REGION"]})


def create_duckdb_secret(con, in_motherduck: bool) -> None:
    """Lets DuckDB read and write the bucket. Connected to MotherDuck, a query can run on MotherDuck's servers or
    on this machine (DuckDB decides per query), so the secret is made in both places."""
    if not in_bucket():
        return
    for where in (["IN MOTHERDUCK"] if in_motherduck else []) + [""]:
        con.execute(f"""
            CREATE OR REPLACE SECRET {SECRET_NAME} {where} (
                TYPE s3,
                KEY_ID '{os.environ["LANDING_ACCESS_KEY_ID"]}',
                SECRET '{os.environ["LANDING_SECRET_ACCESS_KEY"]}',
                REGION '{os.environ["LANDING_S3_REGION"]}',
                ENDPOINT '{os.environ["LANDING_S3_ENDPOINT"]}',
                URL_STYLE 'path',
                SCOPE '{url()}'
            )
        """)
