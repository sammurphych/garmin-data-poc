# Rebuilding the server, or the warehouse, from scratch

These are the steps for when something is lost: the server is gone or broken beyond repair, or MotherDuck's
data is gone. Nothing here is needed day to day.

What each part recovers from:

| Lost | Recovers from |
|---|---|
| The server's secrets, the Airflow login and its history | the nightly backup in `health-backups` ([`airflow/server/backup.sh`](../airflow/server/backup.sh)) |
| The code, the DAGs, the Cube model, the dashboards | this repo |
| The server, network and buckets | Terraform ([`infra/oracle/`](../infra/oracle/)) |
| `raw` (MotherDuck) | the landing bucket, which keeps every file ever loaded |
| `health` (MotherDuck) | `raw`, through SQLMesh |
| The Withings token | the state database (Neon), which isn't on the server |

## The server

1. **Recreate it.** On the laptop:

   ```sh
   cd infra/oracle && terraform init -backend-config=backend.hcl
   terraform plan    # should show only the missing instance being created
   terraform apply
   ```

   A new server gets a **new public IP**, and everything that names the old address has to change (step 6).

2. **Install git and clone the repo** on the new server, as `opc`:

   ```sh
   sudo dnf install -y git
   git clone https://github.com/sammurphych/garmin-data-poc.git && cd garmin-data-poc
   ```

3. **Restore the backup.**
   1. Download the newest object from Oracle console → Buckets → `health-backups`.
   2. On the laptop, decrypt it with the private key from your password manager:

      ```sh
      age -d -i health-backup.key 2026-12-10T023000Z.tar.gz.age | tar -xz    # → backup/
      scp backup/pipeline.env opc@<new ip>:garmin-data-poc/.env
      scp backup/server.env opc@<new ip>:garmin-data-poc/airflow/server/.env
      ssh opc@<new ip> mkdir -p garmin-data-poc/airflow/server/state
      scp backup/passwords.json opc@<new ip>:garmin-data-poc/airflow/server/state/
      ```

   3. If the IP changed, delete the `SITE_ADDRESS=` line from the server's `airflow/server/.env`.
      `install.sh` then writes the new one.

4. **Install:** `airflow/server/install.sh`. It keeps every value already in the `.env` files. It also sets up
   Docker, the firewall, security updates, age, the containers and the deploy and backup timers. The first
   start builds the pipeline's venv, which takes a few minutes.

5. **Restore Airflow's database,** once `docker compose ps` shows Postgres healthy:

   ```sh
   scp backup/airflow.dump opc@<new ip>:/tmp/
   ssh opc@<new ip> 'cd garmin-data-poc/airflow/server && docker compose exec -T postgres pg_restore -U airflow -d airflow --clean --if-exists < /tmp/airflow.dump && rm /tmp/airflow.dump && docker compose restart'
   ```

   Then delete the local `backup/` folder. It holds every secret in plain text.

   If there's no backup at all, skip this step. Airflow starts empty, with the DAGs paused. `garmin_poll`
   treats every recent activity as new once, which is harmless.

6. **If the IP changed,** update everything that names the address. `install.sh` prints the new one.
   - `SITE` in [`.github/workflows/uptime.yml`](../.github/workflows/uptime.yml), and the links in the README
   - `WITHINGS_REDIRECT_URI` in both `.env` files, and the callback URL in the Withings developer dashboard
   - `CUBE_API_URL` in the laptop's `.env`, then `/mcp` in Claude Code
   - the claude.ai connector: remove it and add it again with `https://mcp.<new address>/mcp`
   - the SSH `known_hosts` entry on the laptop (`ssh-keygen -R <old ip>`)

7. **Check:**
   - Through the tunnel, unpause the DAGs in Airflow if they're paused, and trigger `garmin_daily`.
   - The dashboards appear after its `transform` → `dashboards` runs.
   - healthchecks.io's checks go green again within a day.
   - Trigger `health-backup` once (`sudo systemctl start health-backup`) and check the new object in the
     bucket.

## The warehouse (MotherDuck)

**`raw` lost or damaged.** It's an append-only copy of the landing bucket, so drop what's broken and load it
again. For one source:

```sh
uv run --env-file .env python -c "import duckdb, os; duckdb.connect(f\"md:?motherduck_token={os.environ['MOTHERDUCK_TOKEN']}\").execute('DROP SCHEMA raw.garmin CASCADE')"
uv run python -m ingest.load_raw garmin      # or with no source, for all of them
```

Then restate the models that read it: run `uv run python transform/restate.py` for the last 90 days, or a
full `sqlmesh plan prod --restate-model ...`.

**`health` lost too.** SQLMesh's state, in Neon, still lists tables that no longer exist, so start SQLMesh
over:

```sh
uv run sqlmesh -p transform destroy          # clears SQLMesh's state and whatever is left of its tables
uv run sqlmesh -p transform plan prod --auto-apply --no-prompts
```

The Withings token lives in the same Neon database, in the schema `health_app`. SQLMesh doesn't manage that
schema, but this runbook hasn't tested `destroy` against it. If Withings loads fail afterwards, authorise
again with `uv run python -m ingest.withings_auth`.

The full rebuild runs every model over all of history, which takes a while. Cube and the dashboards fail until
it finishes.
