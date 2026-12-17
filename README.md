# My running data, on free tiers

A side project to try some data tools on something I care about: my running. Garmin records every run, Withings every weigh-in, and I wanted personal bests, km splits, pace in the heat and long-term trends without paying for Strava Premium. So this pulls my own data out of Garmin and Withings, models it, and serves it as dashboards and as something I can ask Claude about, on free tiers only. It costs nothing to run.

**Live dashboards: [145-241-234-226.sslip.io](https://145-241-234-226.sslip.io)** (Running, Activities, Weight and Data quality pages).

![Running page: personal bests and the fastest 5 km each year](docs/images/running-bests.png)

![Pace and heart rate by feels-like temperature](docs/images/running-heat.png)

## How it fits together

```mermaid
flowchart LR
  subgraph sources [Sources]
    G[Garmin Connect<br/>Personal API]
    W[Withings scale]
    M[Open-Meteo weather]
  end
  subgraph vm [Oracle Cloud VM: Airflow 3 in Docker]
    C{{new activity or<br/>weigh-in? every 30 min}} --> L[dlt loads]
    B[raw load] -. triggers .-> T[SQLMesh<br/>staging, intermediate, marts]
  end
  G & W --> C
  M --> L
  L --> LZ[(Oracle Object Storage<br/>landing: Parquet files)]
  LZ --> B
  B --> BR[(MotherDuck raw<br/>by source, append-only)]
  BR --> T
  T --> MARTS[(MotherDuck health<br/>marts by domain)]
  MARTS --> EV[Evidence dashboards<br/>Caddy on the Oracle server]
  MARTS --> CU[Cube semantic layer<br/>on the Oracle server]
  CU --> MCP[MCP server] --> CL[Claude]
```
Solid arrows are data; the dotted one is Airflow starting SQLMesh once a raw load has finished.

| Tool | Does | Runs on (free) |
|---|---|---|
| [dlt](https://dlthub.com) | loads Garmin, Withings and Open-Meteo, incrementally, as Parquet files in the landing bucket | the Airflow server |
| [Oracle Object Storage](https://www.oracle.com/cloud/storage/object-storage/) | the landing zone: every file any load wrote, kept for good (versioned; the pipeline's key can't delete) | Oracle Always Free (20 GB) |
| [MotherDuck](https://motherduck.com) | the warehouse (DuckDB in the cloud): a `raw` database (append-only, by source) and a `health` database (staging, intermediate, marts by domain) | MotherDuck free plan |
| [SQLMesh](https://sqlmesh.com) | models raw data into marts: daily health, activities, km splits, best efforts, weather per run; audits and linting | the Airflow server; state in [Neon](https://neon.tech) Postgres |
| [Airflow 3](https://airflow.apache.org) | runs the loads when new data arrives, then the models | Oracle Cloud Always Free VM |
| [Evidence](https://evidence.dev) | the dashboards, built as a static site after every transform | the Oracle server, served by [Caddy](https://caddyserver.com) |
| [Cube](https://cube.dev) | semantic layer (`health`, `training`, `body`, `splits`, `efforts` views) over the marts | the Oracle server, behind Caddy |
| MCP server | lets Claude query Cube: *"How has my 10 km pace changed since last summer?"* | the Oracle server for claude.ai, and locally for Claude Code |
| [ntfy](https://ntfy.sh) | a phone notification when a task fails or data looks wrong | ntfy.sh |
| [healthchecks.io](https://healthchecks.io) | alerts when an expected run *doesn't* happen (see [Monitoring](#monitoring)) | healthchecks.io free plan |
| [Terraform](https://www.terraform.io) | the Oracle network, server, landing bucket and its access as code | the laptop |

## Problems worth a look

- **Nothing the sources sent is lost.** Landing → raw → staging → marts: each load lands as new Parquet files in a bucket, then is appended untouched to a `raw` database in MotherDuck, so when Garmin rescores a night or re-syncs a day, both versions are kept. Staging keeps the latest version of each row, the job a merge would otherwise do. The landing bucket is versioned and the pipeline's key can't delete, so append-only is a permission, not a convention. ([Warehouse layers](#warehouse-layers))
- **Runs, not cron.** Garmin can't notify anyone of a new activity, so Airflow asks every 30 minutes with one small API call that never touches the warehouse, and loads only when something is new. The loads hand over to the models through Airflow Assets, and SQLMesh's `allow_partials` processes today so far, so a run is in the dashboards' data within the hour. ([`airflow/dags/`](airflow/dags/), [`ingest/changes.py`](ingest/changes.py))
- **A token that rotates on every login.** Withings issues a new refresh token each time one is used. It lives in one Postgres row, locked during a refresh so two runs can't spend the same token, and the 3-hour access token is reused, which cuts logins from 48 a day to about 8. ([`ingest/withings_auth.py`](ingest/withings_auth.py))
- **Catching bad data.** SQLMesh audits stop a run on impossible values; flags in the models mark the plausible-but-suspect: an activity recorded as a run whose cadence says ride or walk, GPS jumps, a guest on the scale. A daily Airflow check sends each new flag to the phone, and best efforts skip the bad stretches. ([`int_activities_classified`](transform/models/intermediate/training/int_activities_classified.sql), [`data_checks.py`](transform/data_checks.py))
- **Splits without a splits API.** The Personal API has no splits or laps, so km splits and best efforts (fastest 1 km, mile, 5 km to marathon *within* any run) are calculated from each run's per-second recording. Since 2025 they match Garmin's own figures to 0.1 s. ([`transform/models/marts/training/`](transform/models/marts/training/))
- **Flaky upstream.** Garmin sometimes answers 504 for a recording. That activity is skipped, remembered in dlt's state and fetched again on the next runs, rather than failing the whole load. ([`ingest/garmin_source.py`](ingest/garmin_source.py))
- **Staying free.** The dashboards used to build on Netlify, whose free credits ran out; the server now builds them itself after every transform and Caddy serves them, at no cost and with a free sslip.io hostname instead of a domain. Airflow and the builds fit a 6 GB ARM VM with one web worker and swap. Airflow's UI is reachable only through an SSH tunnel, so the only open ports are SSH and the web server's 80 and 443.
- **Privacy.** Open-Meteo only ever receives a run's start point rounded to about 11 km, never the route; GPS isn't loaded at all.
- **Asking questions.** Claude (Code, or claude.ai through an OAuth-locked remote MCP server) queries the Cube views rather than raw SQL, so answers use the same definitions as the dashboards.

| Path | What it does |
|---|---|
| `ingest/` | dlt sources: Garmin Personal API (`daily_summaries`, `activities` with `split_summaries`, `activity_samples`, `sleep`, `hrv`, `vo2max`), Withings (`measures`: weight and body composition) and Open-Meteo (`hourly` weather for the area each activity starts in); `landing.py` and `load_raw.py` land the files and append them to the `raw` database; `changes.py` has the cheap new-data checks |
| `transform/` | SQLMesh project (`config.py` picks the gateway: `local` or `motherduck`) |
| `tests/` | unit tests for the raw loader: `uv run python -m unittest discover tests` |
| `airflow/` | the DAGs, a local setup (`setup.sh`, `run.sh`) and the server's Docker Compose stack (`server/`) |
| `infra/oracle/` | Terraform for the Oracle Cloud network and server |
| `semantic/` | Cube models and views, the Cube and MCP Dockerfiles, `check_cube.py` (CI's Cube check), MCP servers, local-model chat |
| `dashboards/` | Evidence project; `publish.sh` builds it and publishes it to the folder Caddy serves |

The rest of this README is how to build it yourself.

## Secrets

| Secret | Where | Used by |
|---|---|---|
| Garmin personal API key | `.env` | dlt |
| Landing bucket S3 key (a Customer Secret Key of the `health-landing` user) | `.env` | dlt, the raw loader; MotherDuck holds a copy as a secret to read the bucket |
| MotherDuck token (read/write) | `.env` | dlt, SQLMesh |
| SQLMesh state database URL (Postgres, e.g. Neon) | `.env` | SQLMesh, Withings token |
| Withings client id / secret | `.env` | dlt |
| Withings refresh token (rotates on each login) | table `health_app.withings_token` in the SQLMesh state database | dlt |
| MotherDuck dashboards token (read-only on Business plan, a separate regular token on free) | `.env` as `MOTHERDUCK_READ_TOKEN` (`publish.sh` passes it to Evidence) | Evidence build |
| Airflow's own secrets, the ntfy topic, the MCP server's OAuth client, password and signing key | `airflow/server/.env` on the server, generated by `install.sh` | Airflow, the MCP server |
| healthchecks.io ping key | `airflow/server/.env` on the server as `HC_PING_KEY`, added by hand | Airflow, `deploy.sh` |
| CI's own MotherDuck token (not the pipeline's: the same one in both secrets), SQLMesh state database URL | GitHub Actions secrets `MOTHERDUCK_TOKEN`, `MOTHERDUCK_READ_TOKEN`, `SQLMESH_STATE_DB_URL` | CI/CD |
| The ntfy topic, the healthchecks.io ping key | GitHub Actions secrets `NTFY_TOPIC`, `HC_PING_KEY` | the uptime check |
| The same MotherDuck tokens and state database URL again | GitHub **Dependabot** secrets `MOTHERDUCK_TOKEN`, `MOTHERDUCK_READ_TOKEN`, `SQLMESH_STATE_DB_URL` | CI on Dependabot's pull requests, which GitHub doesn't give the Actions secrets |

`.env` is gitignored (copy it from `.env.example`). The laptop and the Airflow server each have a copy. On the server, Cube and the MCP server don't see it: `airflow/server/service_env.sh` gives each container only the secrets it needs.

If the server or the warehouse is lost, [docs/rebuild.md](docs/rebuild.md) has the steps to rebuild it. To replace a secret after a leak, or before it expires, follow [docs/secrets.md](docs/secrets.md). It lists each secret's places and what to restart, and covers [`airflow/server/set_secret.sh`](airflow/server/set_secret.sh), which sets a value without it showing on screen. The Garmin API key is the one secret that expires by itself (after a year). Put its expiry date in `.env` as `GARMIN_API_KEY_EXPIRES`, and the `data_checks` DAG sends reminders from 30 days before.

## Setup

**0. Tools.** Install `uv` (`brew install uv`) and Node 20+ (`brew install node`, needed for Evidence). Docker is only needed locally to run Cube on the laptop (`semantic/docker-compose.yml`). Then:
```bash
cp .env.example .env      # fill in GARMIN_API_KEY
uv sync --all-groups
```

**1. Garmin key.** In Garmin Connect (web) open the Personal API settings, accept the terms and create a key (1-year expiry). The key is shown only once. Garmin emails you about a week before it expires.

**2. Load locally into `./health.duckdb`** (`WAREHOUSE=local`, `LANDING_BUCKET` empty, so files land in the gitignored `landing/` folder):
```bash
uv run python -m ingest.pipeline              # land every source as Parquet files
uv run python -m ingest.load_raw              # append the new files to raw.duckdb
uv run dlt pipeline garmin_landing_local schema   # check the real column names
```
The staging SQL assumes dlt's flattened names, such as `heart_rate__resting_value` and `sleep_scores__overall__value`. If a field never appears in your data, dlt won't create that column. Adjust `transform/models/staging/<source>/*.sql` to match the schema output.

**3. SQLMesh:**
```bash
cd transform
uv run sqlmesh create_external_models   # typed external models for raw.garmin.*
uv run sqlmesh plan                     # apply to prod (backfills from GARMIN_START_DATE)
uv run sqlmesh fetchdf "select * from wellness.fct_daily_health order by 1 desc limit 5"
```

**4. Switch to MotherDuck.** Create a free account and a read/write token, plus a second token for Evidence and Cube. Read-only (Read Scaling) tokens need the Business plan; on the free plan use a separate regular token so you can revoke it on its own. Set `WAREHOUSE=motherduck` and `MOTHERDUCK_TOKEN` in `.env`, and the landing bucket (`LANDING_*`, see [Warehouse layers](#warehouse-layers)), since MotherDuck can't read files on your laptop. Then run steps 2 and 3 again (`sqlmesh plan` on the motherduck gateway).

**5. Orchestration.** Airflow runs the loads and the models; see [Airflow](#airflow) below to run it on the laptop or a server.

> SQLMesh model changes are applied with `sqlmesh plan` from your laptop. The scheduled runs only run `sqlmesh run` (new intervals and audits) for what is already in prod.

**6. Evidence.** Locally:
```bash
cd dashboards && npm install
EVIDENCE_SOURCE__motherduck__token=<dashboards token> npm run sources && npm run dev
```
On the server, the `dashboards` DAG runs [`dashboards/publish.sh`](dashboards/publish.sh) after every transform: it builds the site and switches Caddy's `current` folder to the new build in one step, so nobody sees a half-built site. Caddy gets its HTTPS certificate from Let's Encrypt for `SITE_ADDRESS` (`airflow/server/.env`), which `install.sh` sets to the server's IP as an sslip.io hostname; put your own domain there instead if you have one.

**7. Cube and the MCP server.** On the server, Cube runs from `semantic/Dockerfile` as a container next to Airflow, and Caddy serves its API at `cube.<SITE_ADDRESS>` (https://cube.145-241-234-226.sslip.io). Its secrets are the dashboards token and `CUBEJS_API_SECRET`, both from `.env`. Set `CUBE_API_URL=https://cube.145-241-234-226.sslip.io/cubejs-api/v1` in the laptop's `.env`. The MCP server is registered for Claude Code by `.mcp.json` in this folder; open the project in Claude Code and approve `health-cube` when asked. Then ask Claude: *"What was my average resting HR last week vs the 4 weeks before?"* The views are `health` (Garmin daily wellness), `training` (activities) and `body` (Withings weight). To run Cube on the laptop instead: `cd semantic && docker compose --env-file ../.env up`, with `CUBE_API_URL=http://localhost:4000/cubejs-api/v1`.

**8. SQLMesh state in Postgres.** Create a free [Neon](https://neon.tech) project and copy its connection string into `.env` as `SQLMESH_STATE_DB_URL`. Move the existing state across:
```bash
cd transform
SQLMESH_STATE_DB_URL= WAREHOUSE=motherduck uv run sqlmesh state export -o ../sqlmesh_state.json   # from MotherDuck
WAREHOUSE=motherduck uv run sqlmesh state import -i ../sqlmesh_state.json                        # into Postgres
WAREHOUSE=motherduck uv run sqlmesh plan                                                          # expect "no changes"
```
The `local` gateway keeps its state in `health.duckdb`.

**9. Withings.** At [developer.withings.com](https://developer.withings.com) create an application (public API integration). Withings rejects localhost callbacks, so register the dashboards' page `https://145-241-234-226.sslip.io/withings-callback.html` (your `SITE_ADDRESS`) (from `dashboards/static/`) and set the same address as `WITHINGS_REDIRECT_URI`. Put the client id and secret in `.env`, then authorise once and load. After you approve, copy the callback page's address; the script watches the clipboard and exchanges the code within Withings' 30-second limit:
```bash
uv run python -m ingest.withings_auth        # browser login; saves the refresh token to Postgres
uv run python -m ingest.pipeline withings    # full history on the first run
cd transform && uv run sqlmesh create_external_models && uv run sqlmesh plan
```

**10. Local model (optional).** Ollama needs macOS 14+, so this uses [llama.cpp](https://github.com/ggml-org/llama.cpp)'s `llama-server`, which has an OpenAI-compatible API with tool calling. Download the `bin-macos-x64` (Intel) or `bin-macos-arm64` build from its releases into `~/.local/llama.cpp/`, then:
```bash
~/.local/llama.cpp/llama-b12262/llama-server -hf unsloth/Qwen3-4B-Instruct-2507-GGUF:Q4_K_M --jinja -c 8192 --port 8080
uv run --group mcp python semantic/local_chat.py      # in another terminal
```
The first start downloads the model (~2.5 GB). `local_chat.py` gives the model the same Cube `query` tool the MCP server gives Claude, so the two can be compared on the same questions. On a CPU-only laptop expect tens of seconds per answer.

**11. claude.ai (browser and app).** The server also runs `semantic/mcp_remote.py` (from `semantic/Dockerfile.mcp`): the same two read-only tools over HTTPS at `mcp.<SITE_ADDRESS>`, behind a sign-in only you can pass. `install.sh` generates its four secrets in `airflow/server/.env`; read them with `ssh opc@<server> grep ^MCP_ garmin-data-poc/airflow/server/.env`. Then in claude.ai (use a personal account; a work account's admins control connectors and can see chats) go to *Settings → Connectors → Add custom connector*:
- **URL:** `https://mcp.145-241-234-226.sslip.io/mcp` (`mcp.<SITE_ADDRESS>/mcp`)
- **Advanced settings:** OAuth Client ID = `MCP_OAUTH_CLIENT_ID`, OAuth Client Secret = `MCP_OAUTH_CLIENT_SECRET`

Click *Connect*. A health-cube page asks for a password: paste `MCP_LOGIN_PASSWORD`, keeping it in a password manager. claude.ai stays signed in for up to 30 days of use.

How it is locked down:
- **One client.** claude.ai is the only OAuth client, and dynamic client registration is off, so nobody else can register one.
- **Redirects.** Sign-in can only send you back to claude.ai's callback.
- **Two secrets.** Getting a token needs both the password and the client secret.
- **Wrong passwords.** After 5 wrong passwords in 15 minutes, sign-in locks for 15 minutes.
- **Tokens.** Access tokens last an hour and only work on this server's `/mcp` address. Refresh tokens rotate and can't be reused.
- **Read-only.** The server holds `CUBEJS_API_SECRET`, never the MotherDuck token. Its logs record sign-ins and the queries asked, never the data returned.
- **Sign out everywhere.** Change `MCP_SIGNING_KEY` in `airflow/server/.env` and run `docker compose up -d mcp` there. That ends every token; reconnect the connector afterwards.

**12. Activity recordings, splits and best efforts.** The `activity_samples` resource loads each activity's per-second recording (time, distance, heart rate, pace, elevation, cadence, power, running dynamics; GPS is left out) from the original FIT file the watch uploaded, decoded by [`ingest/garmin_fit.py`](ingest/garmin_fit.py) into the columns Garmin's per-second JSON had. The Personal API stopped serving that JSON on 17 December 2026. The FIT file has no grade-adjusted pace, which Garmin calculates on its servers, and recordings before July 2025 never had it, so `staging.stg_garmin__activity_samples` estimates it wherever it's missing, with `gap_is_estimated` saying so. The estimate is Garmin's own curve, fitted to the runs that have both: per-km grade-adjusted pace comes out within 0.5 s/km of Garmin's at the median, and 95% of kms within 2.4 s/km, with hilly kms and a run's first km the least exact. SQLMesh turns runs into `training.fct_activity_km_splits` (one row per km), `training.fct_activity_mile_splits` (one row per mile) and `training.fct_best_efforts` (fastest 1 km, mile, 5 km, 10 km, half, 30 km and marathon *within* each run), and Garmin's segment totals into `training.fct_activity_segments`. Cube serves them as the `splits`, `efforts` and `segments` views; VO2max is in `health`.

A run fetches at most a year of recordings (about 1 s each), so the first backfill takes about 18 runs. The incremental models only revisit the last 3 days, so load the history **before** adding the models, or older runs never get splits:
```bash
# from the repo root, with Airflow's Garmin DAGs paused; each pass is up to ~15 min
for i in $(seq 1 18); do WAREHOUSE=motherduck uv run python -m ingest.pipeline garmin || break; done
cd transform && WAREHOUSE=motherduck uv run sqlmesh create_external_models && WAREHOUSE=motherduck uv run sqlmesh plan
```
The server redeploys Cube once CI passes on the push (see [CI/CD](#cicd)). The Personal API has no splits, laps, heart-rate zones or weather endpoints, so splits and best efforts are calculated from the recordings; for 2025 onwards they match Garmin's own `fastest_split_*` figures to 0.1 s.

If a recording still fails after the request retries (Garmin sometimes answers 504), that activity is skipped, logged as a warning and fetched again at the start of the next runs, for up to 5 runs. A FIT file that doesn't decode is skipped with a warning, and manual entries (404, no file) have no recording. Login and other 4xx errors, or more than 5 failures in one run, still fail the run. The Evidence *Running* page shows personal bests, the best each year, pace against the feels-like temperature, and splits for the latest 100 runs. A km / miles toggle on the *Running* and *Activities* pages switches every distance, pace and split; the models have a `_km` and a `_mi` column for each, both converted with the `km_per_mile` variable in `transform/config.py`.

**13. Weather.** `ingest/weather_source.py` loads hourly weather from [Open-Meteo](https://open-meteo.com)'s historical API (free for non-commercial use, no key) for the area each activity started in. Open-Meteo only receives the start point rounded to 0.1° (about 11 km), never the route. `training.fct_activity_weather` has the temperature, feels-like temperature, humidity and wind for each activity, and Cube adds them to the `training` view. Treadmill and gym sessions have no start point, so no weather. The full history is about 500 calls, well within Open-Meteo's 10,000 a day:
```bash
WAREHOUSE=motherduck uv run python -m ingest.pipeline weather
cd transform && WAREHOUSE=motherduck uv run sqlmesh create_external_models && WAREHOUSE=motherduck uv run sqlmesh plan
```
After that every Garmin load is followed by a weather load, which fetches weather for new activities, and fetches the last week again because Open-Meteo revises recent days.

**14. Data quality.** Two layers:
- **SQLMesh audits** stop a run when data is *wrong*: unique keys, not-null columns, value ranges (a resting heart rate between 25 and 120, a weight between 20 and 300 kg), and no best effort faster than 2:11/km, the 1000 m world record, which catches anything the filters below miss. `z_score_non_blocking` on resting heart rate warns about days more than 4 standard deviations from the usual, without stopping the run; on a daily run it only sees the days being processed, so it does most on a full `plan`. SQLMesh's built-in audits include the statistical checks dbt-expectations is known for (`z_score`, `kl_divergence`, `chi_square`, `mean_in_range`, `stddev_in_range`).
- **Flags** mark data that's real but *suspect*, in the models:
  - `staging.stg_garmin__activity_samples.is_gps_jump`: the distance moved faster than 8 m/s since the previous sample *and* 20 m further than the watch's own speed accounts for. The 2:35 "best 1 km" from New York in 2018 was one of these: one second moved 135 m.
  - `training.fct_activity_quality`, one row per activity: the likely real type from the cadence and the watch's speed while moving (run, ride or walk; over 8 m/s for half a minute is a vehicle), `is_type_mismatch` when that disagrees with what was recorded, and `is_gps_suspect` for runs with 3+ jumps.
  - `body.fct_weight_daily.is_suspect`: more than 3 kg from the previous weigh-in within a week, or from the day's lowest reading.

Km splits and best efforts only cover real runs (`intermediate.int_runs`: not rides or walks recorded as runs), and `fct_best_efforts` also leaves out any stretch containing a GPS jump or a vehicle's speed, so one bad second doesn't cost a whole run its other efforts. The Evidence *Data quality* page lists every flag. Airflow's `data_checks` DAG (09:00 UTC) runs `transform/data_checks.py` and sends an ntfy notification for each new flag from the last 14 days, and one for each source past its freshness SLA (see [Monitoring](#monitoring)).

**SQL linting.** Two linters, for different things:
- **SQLMesh's linter** checks correctness against the real tables. It runs on every `sqlmesh plan`, and on its own with `cd transform && uv run sqlmesh lint`. Ambiguous or unknown columns, `SELECT *`, unregistered raw tables and unnamed columns stop the plan; a model without audits is a warning. The rules are in `transform/config.py`.
- **SQLFluff** checks style: layout, capitalisation, aliases, join style. Run `uv run python transform/lint_sql.py` to report problems, or add `--fix` to fix what it can. SQLFluff can't parse SQLMesh's `MODEL (...)` header or `@macros`, so the script hides them while SQLFluff runs and puts them back after a fix, so don't run `sqlfluff` directly. The rules are in `.sqlfluff`. Check a fix before committing it: AL05 once deleted an alias that named a `VALUES` list's columns.

Both run before a commit that changes the models, from `.githooks/pre-commit` (SQLFluff on the staged models only). Turn the hook on once per clone with `git config core.hooksPath .githooks`; skip it for one commit with `git commit --no-verify`.

## Warehouse layers

Two MotherDuck databases: `raw` is what the sources sent, by source and append-only; `health` is what SQLMesh
builds from it. The layout follows dbt Labs' project structure (staging, intermediate, marts by domain); in
medallion terms, raw is bronze, staging is silver and the marts are gold.

| Layer | Where | What's in it | Rule |
|---|---|---|---|
| Landing | Oracle bucket `health-landing`, `<source>/<table>/<YYYY>/<MM>/<DD>/<load_id>.parquet` | each load's rows exactly as dlt wrote them | files are added, never deleted |
| Raw | `raw.garmin.*`, `raw.withings.*`, `raw.weather.*` | every landed file's rows, plus `_landed_file` and `_loaded_at` | append-only: every version ever sent |
| Staging | `health.staging.stg_<source>__<table>`, one per raw table | the latest version of each row, typed and renamed | views, rebuilt from raw at any time |
| Intermediate | `health.intermediate.int_*` | logic several marts share: what each activity really was (`int_activities_classified`) and which are runs (`int_runs`) | not for the dashboards or Cube |
| Marts | `health.training.*`, `health.wellness.*`, `health.body.*`, `health.core.dim_date` | facts and dimensions by domain, for Cube and the dashboards | rebuilt from the layers below |

The model files follow the same shape: `transform/models/staging/<source>/`, `intermediate/<domain>/` and
`marts/<domain>/`.

**Landing.** Every resource is loaded with `write_disposition="append"` to dlt's `filesystem` destination ([`ingest/landing.py`](ingest/landing.py)). dlt writes a marker in `_dlt_loads/` when a load completes, and keeps its own state (how far each resource has loaded) in the bucket too, so any machine carries on where the last stopped.

**Raw** is the warehouse's untouched copy, loaded like Snowflake's `COPY INTO` ([`ingest/load_raw.py`](ingest/load_raw.py)). Each run appends the files of completed loads that aren't yet in the source's manifest, `raw.<source>._loaded_files`, in one transaction with it, so a rerun loads nothing twice. New fields become new columns. It only ever runs `CREATE`, `ADD COLUMN` and `INSERT`; a unit test fails if it issues anything that changes or removes rows, and `data_checks` alerts if a table ever has fewer rows than its manifest says were appended. Raw sits outside SQLMesh (as external models), so a plan can never rebuild or drop it.

**Staging** keeps the latest version with two macros ([`transform/macros/latest.py`](transform/macros/latest.py)): `@latest_version(key)` for rows (the latest load wins), and `@latest_load(activity_id)` for recordings, which are replaced as a whole. Each staging model dedupes in a `latest` CTE before anything else, so windows such as GPS-jump detection never see two copies of a recording.

**Permissions.** The pipeline has its own Oracle user, `health-landing`, which may only use S3 keys (no console) and may list, read and write objects in this one bucket, never delete them. Writing needs `OBJECT_OVERWRITE` because uploads in parts require it; the bucket is versioned, so an overwrite keeps the old version. A lifecycle rule lets Oracle clear uploads that fail halfway. DuckDB reads the bucket through a secret held both in MotherDuck and in the local session (a query can run in either place); it doesn't write to it, because its multipart uploads fail against Oracle's S3 API. SQLMesh attaches both databases through its `catalogs` setting (`transform/config.py`): with `database` alone it attaches only one.

**Late edits and deletions.** Neither Garmin nor Withings can say what changed since a date, so the daily loads only revisit the last 3 days. On Sundays the `true_up` DAG lists every activity and weigh-in, and writes a row to `raw.<source>.full_listings` saying that load was a complete list. Edits of any age arrive as new versions. A record with a complete list taken after its latest version wasn't in that list, so it was deleted at the source: staging marks it `is_deleted` with `deleted_at` (a soft delete), the marts leave it out, and `core.fct_deleted_records` lists it for the Data quality page. Raw keeps every version, so a record that reappears comes back on its own. The true-up then restates the marts (`transform/restate.py`), which also clears deleted activities out of the incremental models.

**Replay.** Raw can be rebuilt from the bucket: drop a `raw.<source>` schema and run `uv run python -m ingest.load_raw <source>`. That's how the `raw` database was first filled, and it matched the earlier copy row for row. The history from before 7 December 2026 is in `<source>/<table>/backfill/`, a copy of the merged tables at the time, so it holds their latest versions only.

## Airflow

**On the laptop.** `airflow/dags/` has the pipeline as Airflow 3 DAGs that run when new data arrives instead of once a day. Airflow lives in its own venv (`airflow/.venv`) because it pins hundreds of packages, and its tasks run the pipeline in the project's venv with `uv run`. Its config, SQLite database and logs are in `airflow/home/` (gitignored).
```bash
airflow/setup.sh                       # once: installs Airflow 3.3.2, creates its database and pools
airflow/run.sh standalone              # scheduler and UI on http://localhost:8080 (no login locally)
airflow/run.sh dags test garmin_poll   # one run of one DAG in the terminal
```
| DAG | Runs | Does |
|---|---|---|
| `garmin_poll` | every 30 min | asks Garmin for the last 3 days' activities (`ingest/changes.py`); only if one is new, lands Garmin and loads it into raw, then the same for weather |
| `garmin_daily` | 07:00 UTC | the same whatever happened, for sleep, HRV, steps and Garmin's corrections |
| `withings_poll` | every 30 min | asks Withings for weigh-ins changed since the last load; only if there are any, lands Withings and loads it into raw |
| `transform` | when `raw_weather` or `raw_withings` updates | `sqlmesh run prod --ignore-cron` |
| `true_up` | Sunday 03:00 UTC | lists every Garmin activity and Withings weigh-in, fetches Garmin's daily data again for 90 days and the recordings of activities whose distance or duration changed, then restates the marts (`transform/restate.py`) |
| `dashboards` | when `transform` updates the `marts` asset | builds the Evidence site and publishes it to Caddy (server only) |
| `data_checks` | 09:00 UTC | phone notifications for new data-quality flags, stale Garmin data and any raw table that lost rows (step 14) |

Each source loads in two tasks, `land_<source>` then `load_raw_<source>`, so a failed raw load retries without calling the API again. The loads hand over to `transform` through Airflow Assets: a raw load task with `outlets=[asset]` records an event when it succeeds, and `transform` is scheduled on those assets. The checks are single API calls that don't touch MotherDuck, so polling costs no warehouse compute. The models have `allow_partials`, so `--ignore-cron` processes today so far and new data reaches the marts within the hour, not after midnight; a plain `sqlmesh run` still only processes finished days. One-slot pools (`garmin_api`, `withings_api`) stop two DAGs loading the same source at once. The Airflow Variable `garmin_seen_activity_ids` holds the activity ids already loaded.

Garmin's Personal API can't notify us of new activities, so `garmin_poll` stays a poll. Withings can call a webhook, which needs a public URL; the server now has one (Caddy), so that's possible, but it still polls for now.

The DAGs start paused. With `catchup=False` Airflow still runs the latest missed slot as soon as a DAG is switched on or the laptop wakes, so switching DAGs on can start a run straight away. Every run, wherever it runs, reads and writes the Withings token in `health_app.withings_token` with the row locked, and reuses the 3-hour access token until it nearly expires. The setup script swaps two pins in Airflow's constraints file (cryptography and libcst) for versions with Intel-Mac wheels.

**On a server (Oracle Cloud Always Free).** `airflow/server/` runs the same DAGs with Docker Compose: Postgres for Airflow's database, the scheduler with the LocalExecutor, the DAG processor, the triggerer, the API server and Caddy for the dashboards. The tasks' `uv run` builds the pipeline's venv in `airflow/server/state/` (gitignored) on first start. The UI listens only on the server's `127.0.0.1:8080`, so it isn't open to the internet; reach it through a tunnel and log in as `admin` with the password in `airflow/server/state/passwords.json`.
```bash
# on the server (Oracle Linux 9 or Ubuntu, ARM), once; the user is opc on Oracle Linux, ubuntu on Ubuntu
sudo dnf install -y git   # Oracle Linux only
git clone https://github.com/sammurphych/garmin-data-poc.git
# on the laptop
scp .env opc@<server>:garmin-data-poc/
# on the server: installs Docker, generates Airflow's secrets in airflow/server/.env, starts everything
garmin-data-poc/airflow/server/install.sh
# on the laptop, to use the UI at http://localhost:8080
ssh -N -L 8080:localhost:8080 opc@<server>
# deploys after that are automatic: see CI/CD below
```
Run Airflow in one place at a time: pause the laptop's DAGs (or stop `standalone`) before switching the server's on. The server's install script also prints an [ntfy](https://ntfy.sh) topic: subscribe to it in the ntfy phone app, and every task that fails after its retries sends a notification with the error and a link to its log.

An Oracle Always Free A1 instance (1 OCPU, 6 GB, Oracle Linux 9) is enough. Creating one may fail with "out of capacity"; another availability domain or a later try usually works.

## Monitoring

Three kinds of alert, all to the ntfy phone app:

- **Something failed.** Every Airflow task that fails after its retries, and every failed deploy, sends a notification with the error.
- **Something didn't happen.** A failure alert can't fire if the server, Docker or the scheduler has stopped, so the regular jobs also ping [healthchecks.io](https://healthchecks.io) when they finish, and healthchecks.io alerts when a ping is late (a dead-man's switch). Airflow pings from each DAG's last `heartbeat` task (`health_common.ping_healthcheck`), and `deploy.sh` pings at the end of every run.
- **The data is stale.** The `data_checks` DAG compares each source's newest day with its freshness SLA (`FRESHNESS` in [`transform/data_checks.py`](transform/data_checks.py)). This catches loads that succeed but bring nothing, such as an expired Garmin key.

From outside, [`.github/workflows/uptime.yml`](.github/workflows/uptime.yml) fetches the dashboards, Cube's `/readyz` and the MCP server's `/healthz` every 15 minutes. It sends ntfy if any fails, and pings healthchecks.io when all pass.

| healthchecks.io check | Pinged by | Period | Grace |
|---|---|---|---|
| `deploy` | `deploy.sh`, every 5 minutes | 5 min | 30 min |
| `transform` | the `transform` DAG, after new data (at least the daily Garmin load) | 1 day | 6 h |
| `data-checks` | the `data_checks` DAG, 09:00 UTC | 1 day | 2 h |
| `true-up` | the `true_up` DAG, Sunday 03:00 UTC | 7 days | 1 day |
| `uptime` | the uptime workflow, every 15 minutes | 15 min | 1 h |
| `backup` | `backup.sh`, 02:30 UTC | 1 day | 2 h |

**Setup.** Create a healthchecks.io project and add its ntfy integration with the same topic. Copy the project's ping key into `airflow/server/.env` as `HC_PING_KEY`, and into the GitHub secrets `HC_PING_KEY` and `NTFY_TOPIC`. Each check is created on its first ping (`?create=1`); then set its period and grace as above.

## CI/CD

GitHub Actions, in one workflow ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) whose jobs each run only when their part of the repo changed:

| Job | Runs when these change | Checks |
|---|---|---|
| `lint` | always | the pre-commit hooks ([`.pre-commit-config.yaml`](.pre-commit-config.yaml)): Ruff, a [gitleaks](https://github.com/gitleaks/gitleaks) secrets scan, YAML and TOML syntax, no large files |
| `python` | `ingest/`, `tests/`, dependencies | the unit tests |
| `airflow` | `airflow/` | every DAG imports (`airflow/check_dags.py`), with Airflow installed against its constraints |
| `transform` | `transform/`, dependencies | SQLFluff, then SQLMesh's bot on a pull request, or the prod deploy on main |
| `cube` | `semantic/`, `transform/` | starts Cube from `semantic/Dockerfile` and queries every member of every cube and view (`semantic/check_cube.py`) |
| `dashboards` | `dashboards/`, `transform/` | builds the Evidence site, which runs every source query and page |
| `terraform` | `infra/` | `fmt -check` and `validate` |
| `ci-ok` | always | that no job above failed: the one check branch protection requires, since skipped jobs pass |

**SQLMesh's bot is the state-based "slim CI".** On a pull request it compares the models with prod's state and builds only the changed ones and everything downstream of them, in an environment `pr_<number>`; the rest is prod's tables, reused. It comments the plan prod would get, with each change marked breaking or not. The `cube` and `dashboards` jobs then run against that environment (they rewrite the schemas to `training__pr_<number>` and so on), so a model change that would break Cube or a dashboard fails the pull request, not production. When the pull request closes, [`pr-closed.yml`](.github/workflows/pr-closed.yml) retires its environment.

**Deploying.** On a push to main, `transform` runs `sqlmesh plan` on prod, which only swaps views to the tables the pull request already built. Once every job has passed, `release` moves the `production` branch to the commit. The server deploys from that branch itself: a systemd timer runs [`airflow/server/deploy.sh`](airflow/server/deploy.sh) every 5 minutes, which fast-forwards the checkout, rebuilds the containers whose files changed (Airflow, Cube, the MCP server) and rebuilds the dashboards if they changed. Nothing outside can reach into the server, and the public repo needs no credentials to pull. A failed deploy sends an ntfy notification. Terraform is applied by hand.

**Guardrails.** A ruleset on `main` requires a pull request and a passing `ci-ok`, and blocks force-pushes; the owner can bypass it when needed. The actions are pinned to commit SHAs, so a moved tag can't change what runs with the repo's secrets. [Dependabot](.github/dependabot.yml) opens one pull request a month per ecosystem (the actions, Python and npm packages, Docker images, the Terraform provider), plus security fixes as soon as an alert appears, and each one runs the full CI, with the warehouse secrets from the Dependabot secrets store. Airflow is the exception and is upgraded by hand, together with its constraints. GitHub's secret scanning and push protection reject a pushed token. Locally, `uv run pre-commit install` runs the same hooks on every commit.

To set it up (repo Settings):
- **Rules > Rulesets:** a branch ruleset for `main` with "Require a pull request", "Require status checks to pass" (`ci-ok`) and "Block force pushes", and yourself in the bypass list.
- **Code security:** turn on secret scanning and push protection.

## Backups

Almost everything rebuilds by itself:
- **The data:** raw is replayed from the landing bucket, and the marts are rebuilt from raw.
- **dlt's state** is kept in that bucket too.
- **The Withings token** is in the state database.

What only the server has is backed up every night by [`airflow/server/backup.sh`](airflow/server/backup.sh), at 02:30 UTC through the `health-backup` timer:
- both `.env` files
- the Airflow login
- a dump of Airflow's database: its run history, and the Variables the DAGs keep

The backup is encrypted with [age](https://age-encryption.org) to the public key in `airflow/server/backup.pub` before it leaves the server, then uploaded to the `health-backups` bucket ([`infra/oracle/backups.tf`](infra/oracle/backups.tf)), which keeps each backup for 30 days. The private key never goes near the server, so the server can write backups but can't read them. The pipeline's user can only *create* objects in that bucket, so a compromised server can't delete its own backups either. A failed backup sends an ntfy alert, and a missing one shows up on healthchecks.io.

**Setup.**
1. On the laptop, install [age](https://github.com/FiloSottile/age/releases) (`brew install age`, or the release's `age` and `age-keygen` binaries in `~/.local/bin`), then run `age-keygen -o health-backup.key`. Version 1.4 makes a post-quantum key (`age1pq1…`), which the plain `age` binary encrypts to without a plugin.
2. Keep that key file in your password manager, not in the repo.
3. Commit the public key it prints (`age1...`) as `airflow/server/backup.pub`.

To restore, follow the steps at the top of `backup.sh`; [docs/rebuild.md](docs/rebuild.md) has the whole server rebuild.

## Infrastructure as code (Terraform)

`infra/oracle/` describes the Oracle Cloud resources in Terraform: the VCN with its public and private subnets, gateways, route tables and security lists (SSH, and 80 and 443 for Caddy, open to the internet), the A1 server, and the landing bucket with the pipeline's user, group and policy (`storage.tf`). They were first made by hand in the console, then adopted with Terraform's `import` blocks and `plan -generate-config-out`, and the generated code was rewritten until `terraform plan` showed no changes, so the import itself changed nothing. The server, the VCN and the bucket have `prevent_destroy`, and a newer Oracle Linux image doesn't replace the running server. The bucket and its access were written in Terraform from the start; `terraform.tfvars` also needs `landing_user_email` for the pipeline's user.

```bash
# once: an API key from the Oracle console (My profile → API keys) in ~/.oci/config, and the tenancy OCID
cp infra/oracle/terraform.tfvars.example infra/oracle/terraform.tfvars
cp infra/oracle/backend.hcl.example infra/oracle/backend.hcl   # then set the namespace in it
cd infra/oracle && terraform init -backend-config=backend.hcl
terraform plan     # expect "No changes"
```
**State.** Terraform's state is in the `health-tfstate` bucket (`state.tf`), not on the laptop. It has versioning on, so every earlier state can be restored, and Terraform locks it while a plan or apply runs. Any machine with the API key and `backend.hcl` works on the same state. The bucket is made by this same configuration. That's safe because it has `prevent_destroy`, so no apply can delete the state it's stored in. A new setup creates it first: comment out the `backend` block, `terraform apply -target=oci_objectstorage_bucket.tfstate`, restore the block, then `terraform init -migrate-state -backend-config=backend.hcl`.

## Notes and limits
- The Garmin Personal API is read-only and covers your own data only. Rate limits aren't published, so the client pauses 0.5s between calls. Max ranges are 1 year (daily summaries), 31 days (sleep) and 28 days (HRV, conservative).
- Every run re-pulls the last 3 days, because Garmin revises recent days. Neither Garmin nor Withings can say what changed since a date, so edits older than that, and deletions, only arrive with the weekly `true_up`. Raw keeps every copy, staging keeps the latest per natural key, and SQLMesh `lookback 3` reprocesses the same days.
- SQLMesh state for the motherduck gateway is in Postgres when `SQLMESH_STATE_DB_URL` is set, and in MotherDuck otherwise.
- Withings rotates its refresh token on every use, so the token lives in one place, `health_app.withings_token` in the SQLMesh state database (Neon), which every run reads and updates. Withings asks for at most one poll per user every 10 minutes.
- Cube's API needs a JWT signed with `CUBEJS_API_SECRET`, which the MCP server creates per request. Cube and the MCP server used to run on Render's free tier, which sleeps after 15 idle minutes (30-60 s for the next query); on the server they're always up.
