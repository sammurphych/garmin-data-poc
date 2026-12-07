"""Checks the Cube model against the warehouse: every cube and view is queried with all its members, so a
renamed table or column (in SQLMesh or in the model) fails here instead of in Cube on Render.

    uv run --no-project --with httpx --with pyjwt python semantic/check_cube.py http://localhost:4000

Run by CI (.github/workflows/ci.yml) against Cube started from semantic/Dockerfile, with CUBEJS_API_SECRET
the same as the container's. On a pull request CI first points the cubes at its SQLMesh environment.
"""

from __future__ import annotations

import os
import sys
import time

import httpx
import jwt


def wait_until_ready(client: httpx.Client, timeout_s: int = 180) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if client.get("/readyz").status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(3)
    raise SystemExit(f"Cube wasn't ready after {timeout_s} s")


def load(client: httpx.Client, query: dict, timeout_s: int = 120) -> dict:
    """Cube answers "Continue wait" while a query runs; ask again until it has the result."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        response = client.post("/cubejs-api/v1/load", json={"query": query})
        body = response.json()
        if body.get("error") != "Continue wait":
            return body
        time.sleep(1)
    return {"error": f"no answer after {timeout_s} s"}


def main(url: str) -> int:
    token = jwt.encode({"sub": "ci"}, os.environ["CUBEJS_API_SECRET"], algorithm="HS256")
    with httpx.Client(base_url=url, headers={"Authorization": token}, timeout=60) as client:
        wait_until_ready(client)
        meta = client.get("/cubejs-api/v1/meta")
        if meta.status_code != 200:
            print(f"The model doesn't compile: {meta.text}")
            return 1
        failures = 0
        for cube in meta.json()["cubes"]:
            query = {
                "measures": [m["name"] for m in cube.get("measures", [])],
                "dimensions": [d["name"] for d in cube.get("dimensions", [])],
                "limit": 1,
            }
            result = load(client, query)
            if "error" in result:
                failures += 1
                print(f"FAIL {cube['type']} {cube['name']}: {result['error']}")
            else:
                print(f"ok   {cube['type']} {cube['name']} "
                      f"({len(query['measures'])} measures, {len(query['dimensions'])} dimensions)")
        return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "http://localhost:4000"))
