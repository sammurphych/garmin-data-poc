# Secrets: where each one lives, and how to replace it

Use this when a secret leaks, or when it's due to expire. Nothing here rotates on a schedule. The goal is
that replacing any one secret takes a few minutes and breaks nothing.

The secrets that already renew themselves aren't covered here, because they never need replacing by hand:

- the Withings refresh token (a new one on every login, saved in the state database)
- the MCP server's access tokens (short-lived JWTs)
- CI's `GITHUB_TOKEN` (one per job)

## The rule for every rotation

1. **Issue the new secret** while the old one still works, where the provider allows it.
2. **Update every place in its row below.** The places are listed in full, and a missed one is the usual
   cause of a failure later.
3. **Restart what the row says**, then check that it works.
4. **Revoke the old secret.**

Set each value with [`airflow/server/set_secret.sh`](../airflow/server/set_secret.sh). It asks for the value
silently, so the value never shows on screen, in shell history or in a chat:

```sh
# the laptop's .env
airflow/server/set_secret.sh .env NAME
# the server's pipeline .env (the repo root on the server)
ssh -t opc@145.241.234.226 garmin-data-poc/airflow/server/set_secret.sh garmin-data-poc/.env NAME
# the server's own .env (Airflow, the MCP server, alerts)
ssh -t opc@145.241.234.226 garmin-data-poc/airflow/server/set_secret.sh garmin-data-poc/airflow/server/.env NAME
```

GitHub secrets are set in the repo under Settings → Secrets and variables. **Actions** and **Dependabot** are
two separate stores, and Dependabot's pull requests only see the second.

**Restarts.**

- **Nothing:** the pipeline's tasks read the server's `.env` afresh on every run, so a change to it needs no
  restart.
- **The containers:** a change to anything Cube, the MCP server or Airflow itself read needs this, which
  rewrites their env files and recreates the containers whose settings changed:

  ```sh
  ssh opc@145.241.234.226 'cd garmin-data-poc/airflow/server && ./service_env.sh && docker compose up -d'
  ```

## The secrets

| Secret | Expires | Lives in | Restart |
|---|---|---|---|
| `GARMIN_API_KEY` | **after 1 year** | laptop `.env`, server `.env` | nothing |
| `MOTHERDUCK_TOKEN` (read/write: the pipeline's) | when you choose one | laptop `.env`, server `.env` | nothing |
| `MOTHERDUCK_READ_TOKEN` (dashboards, Cube) | when you choose one | laptop `.env`, server `.env` | containers |
| CI's MotherDuck token (`github-ci` in MotherDuck) | when you choose one | GitHub Actions + Dependabot, as both `MOTHERDUCK_TOKEN` and `MOTHERDUCK_READ_TOKEN` | nothing |
| `SQLMESH_STATE_DB_URL` (Neon password) | no | laptop `.env`, server `.env`, GitHub Actions + Dependabot | nothing |
| `LANDING_ACCESS_KEY_ID` / `LANDING_SECRET_ACCESS_KEY` | no | laptop `.env`, server `.env` | nothing |
| `WITHINGS_CLIENT_ID` / `WITHINGS_CLIENT_SECRET` | no | laptop `.env`, server `.env` | nothing |
| `CUBEJS_API_SECRET` | no | laptop `.env`, server `.env` | containers |
| `MCP_OAUTH_CLIENT_SECRET`, `MCP_LOGIN_PASSWORD`, `MCP_SIGNING_KEY` | no | server `airflow/server/.env` | containers |
| `NTFY_TOPIC` | no | server `airflow/server/.env`, GitHub Actions, healthchecks.io's ntfy integration, the phone app | containers |
| `HC_PING_KEY` | no | server `airflow/server/.env`, GitHub Actions | containers |
| OCI API key (Terraform) | no | laptop `~/.oci/` | nothing |
| SSH key for `opc@` the server | no | laptop `~/.ssh/`, server `~/.ssh/authorized_keys`, [`infra/oracle/ssh/opc.pub`](../infra/oracle/ssh/opc.pub) | nothing |
| The backups' age key | no | private key: your password manager; public key: [`airflow/server/backup.pub`](../airflow/server/backup.pub) | nothing |
| Airflow's own (`POSTGRES_PASSWORD`, `FERNET_KEY`, `JWT_SECRET`, `API_SECRET_KEY`, the admin password) | no | server `airflow/server/.env`, `state/passwords.json` | see below |

### Garmin API key

- **Issue:** Garmin Connect on the web → Personal API → create a key. Note its expiry date.
- **Update:** set `GARMIN_API_KEY` in both `.env` files. Then set `GARMIN_API_KEY_EXPIRES` to the expiry
  date (`YYYY-MM-DD`) in the server's `.env`, and in the laptop's to keep them the same.
- **Check:** trigger `garmin_daily` in Airflow.
- **Revoke** the old key in Garmin Connect.
- **Reminders:** the `data_checks` DAG sends an ntfy reminder 30, 14 and 7 days before
  `GARMIN_API_KEY_EXPIRES`, then every day from 3 days out (`EXPIRING_SECRETS` in
  [`transform/data_checks.py`](../transform/data_checks.py)).

### MotherDuck tokens

CI has one token of its own, `github-ci`, in both of its MotherDuck secrets. A leak from CI (a log, or an
action you didn't mean to trust) is then fixed by replacing that one token, with the server untouched, and
the other way round. On MotherDuck's free plan every token can do everything, so this doesn't limit what a
leaked token can do. It only means each one can be revoked by itself. The server keeps its separate read
token so that Cube and the dashboards never hold the pipeline's token. In CI the split makes no difference.

- **Issue:** MotherDuck → Settings → Access tokens → create one. You can give it an expiry.
- **Update:** set it in every place in its row.
- **Check:**
  - the pipeline's read/write token: trigger `transform` in Airflow
  - CI's token: re-run CI on any open PR
  - read token: trigger `dashboards`, and run `semantic/check_cube.py` against the server
- **Revoke** the old token in MotherDuck.
- If you give a token an expiry, add it to `EXPIRING_SECRETS` with its own `_EXPIRES` date, so it gets
  reminders too.

### State database URL (Neon)

- **Issue:** Neon console → the project → Roles → reset the password. **This revokes the old password
  straight away, so there's no overlap.**
- Do it while no DAG is running, then update every place in its row quickly.
- **Check:** trigger `transform`.
- The Withings refresh token is stored in this database, but it doesn't change.

### Landing bucket key

- **Issue:** OCI console → Identity → Domains → Default → Users → `health-landing` → Customer secret keys →
  Generate. The user can have two keys at once, so the old one keeps working meanwhile.
- **Update:** set both `LANDING_*` values in both `.env` files.
- **Check:** trigger `garmin_daily`. Its raw load also replaces MotherDuck's copy of the key, because every
  load recreates it.
- **Revoke:** delete the old key in the console.

### Withings app credentials

- **Issue:** if the Withings developer dashboard lets you regenerate the secret, update
  `WITHINGS_CLIENT_SECRET` in both `.env` files.
- If it doesn't, create a new app:
  1. Update `WITHINGS_CLIENT_ID` and `WITHINGS_CLIENT_SECRET`.
  2. Set the app's callback to `https://<site>/withings-callback.html`.
  3. Authorise again: `uv run python -m ingest.withings_auth`.
- If only the refresh token leaked, authorising again replaces it.

### Cube API secret

- **Issue:** `openssl rand -hex 32`.
- **Update:** set `CUBEJS_API_SECRET` in both `.env` files.
- **Restart** the containers. Cube and the MCP server must both have the new value.
- **Check:**
  - Run `/mcp` in Claude Code to reconnect the local health-cube server.
  - Ask the claude.ai connector a question.
- CI makes up its own secret for every run, so there's nothing to change in GitHub.

### The MCP server's OAuth values

- **Issue:** `openssl rand -hex 32` for each (`hex 24` is enough for the password).
- **Update:** set them in the server's `airflow/server/.env`.
- **Restart** the containers.
- Changing `MCP_SIGNING_KEY` logs every client out.
- If the client secret changed, remove the claude.ai connector and add it again, with the new values from:
  `ssh opc@145.241.234.226 grep ^MCP_ garmin-data-poc/airflow/server/.env`

### Alert channels: the ntfy topic and the healthchecks.io ping key

- **ntfy:** anyone who knows the topic can read your alerts and send fake ones. To replace it, pick a new
  random topic (`health-airflow-$(openssl rand -hex 12)`) and change it in every place in its row:
  1. the server's `airflow/server/.env`
  2. the GitHub secret
  3. healthchecks.io → Integrations → ntfy
  4. the phone app's subscription

  Then restart the containers.
- **Ping key:** healthchecks.io → project Settings → Ping key → revoke and create a new one. Update the
  server and the GitHub secret, then restart the containers.

### OCI API key (Terraform)

- **Issue:** OCI console → your user → API keys → Add API key. Save the private key in `~/.oci/` and point
  `~/.oci/config` at it.
- **Check:** `terraform -chdir=infra/oracle plan` should show no changes.
- **Revoke:** delete the old key in the console.
- Never paste the private key anywhere.

### SSH key

1. Make a new key pair on the laptop.
2. Append the new public key to the server's `~/.ssh/authorized_keys`.
3. Check that it logs in.
4. Replace [`infra/oracle/ssh/opc.pub`](../infra/oracle/ssh/opc.pub) with it, so a rebuilt server gets the
   new key. Terraform ignores the key on the running instance, so this changes nothing today.
5. Remove the old key from `authorized_keys`.

### The backups' age key

1. `age-keygen -o health-backup.key`, then commit the new public key as `airflow/server/backup.pub`.
2. Once that's deployed, new backups are encrypted to the new key.
3. Keep the old private key until the last backup made with it is past its 30 days.

A leaked private key only exposes backups made with it, so it's the same secrets as the `.env` files: rotate
those too.

### Airflow's own secrets

These are only reachable from the server: Airflow's UI is behind the SSH tunnel. Replace them only after a
leak.

- **The admin password:** edit `state/passwords.json`, then restart the containers.
- **`FERNET_KEY`:** it encrypts Airflow's stored connections and variables. Set it to `new,old` (both,
  comma-separated), run `docker compose exec scheduler airflow rotate-fernet-key`, then set it to the new
  key alone.
- **`POSTGRES_PASSWORD`:**
  1. Run `ALTER USER airflow PASSWORD '...'` in the Postgres container.
  2. Update the password in `.env`.
  3. Restart the containers.
- **`JWT_SECRET` and `API_SECRET_KEY`:** replace them, then restart the containers. This logs out the UI.
