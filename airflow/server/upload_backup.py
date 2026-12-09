"""Uploads an encrypted backup, read from stdin, to the health-backups bucket. backup.sh runs it in the scheduler
container, where the pipeline's venv has the same S3 client the landing zone uses (ingest/landing.py).

    python airflow/server/upload_backup.py <object name> < backup.tar.gz.age

The landing user may only create objects in that bucket, so a backup can't be overwritten or deleted from here;
the bucket's lifecycle rule deletes them after 30 days.
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from dotenv import load_dotenv  # noqa: E402

from ingest import landing  # noqa: E402

BUCKET = "health-backups"  # infra/oracle/backups.tf


def main(name: str) -> None:
    load_dotenv(REPO_ROOT / ".env")
    if not landing.in_bucket():
        sys.exit("LANDING_BUCKET isn't set: backups use the landing user's key, so they need the bucket set up.")
    data = sys.stdin.buffer.read()
    if not data:
        sys.exit("Nothing on stdin to upload.")
    landing.filesystem().pipe_file(f"{BUCKET}/{name}", data)
    print(f"Uploaded {len(data)} bytes to {BUCKET}/{name}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    main(sys.argv[1])
