#!/bin/sh
# Sets up Airflow on a fresh Oracle Linux 9 or Ubuntu server (an Oracle Cloud Always Free VM), from the cloned repo:
#
#   sudo dnf install -y git        # Oracle Linux only; Ubuntu has git
#   git clone https://github.com/sammurphych/garmin-data-poc.git && cd garmin-data-poc
#   (copy the laptop's .env to the repo root first: scp .env <user>@<server>:garmin-data-poc/)
#   The user is opc on Oracle Linux and ubuntu on Ubuntu.
#   airflow/server/install.sh
#
# Safe to run again: it keeps the generated secrets and the database, and rebuilds and restarts the rest.
set -e
cd "$(dirname "$0")"
REPO="$(cd ../.. && pwd)"

[ -f "$REPO/.env" ] || { echo "Copy the pipeline's .env to $REPO/.env first (scp from the laptop)."; exit 1; }
chmod 600 "$REPO/.env"

# Security updates for the operating system, installed automatically every day (no reboots).
./os_updates.sh

# A 2 GB swap file, so a memory spike (the first venv build, a big SQLMesh run) slows down instead of crashing.
if ! swapon --show | grep -q /swapfile; then
  sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
  grep -q /swapfile /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

if ! command -v docker >/dev/null; then
  if command -v dnf >/dev/null; then
    # Oracle Linux: Docker's own script doesn't cover it, but Docker's RHEL packages work on it.
    sudo dnf install -y dnf-plugins-core
    sudo dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
    sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
    sudo systemctl enable --now docker
  else
    curl -fsSL https://get.docker.com | sudo sh
  fi
  sudo usermod -aG docker "$USER"
fi
# The first run adds us to the docker group, which only applies to new logins, so use sudo until then.
DOCKER="docker"; docker info >/dev/null 2>&1 || DOCKER="sudo docker"

# age, which encrypts the nightly backups (backup.sh): a pinned release, checked against its checksum.
AGE_VERSION=v1.4.0
AGE_SHA256_ARM64=2d6f8a8c3eb30f365103993601a71fce71e57eeccf6a4c43c42192f899eab436
if [ "$(/usr/local/bin/age --version 2>/dev/null)" != "$AGE_VERSION" ]; then
  [ "$(uname -m)" = aarch64 ] || { echo "install.sh pins age for arm64 only: add this machine's checksum." >&2; exit 1; }
  tmp=$(mktemp -d)
  curl -fsSL -o "$tmp/age.tar.gz" "https://github.com/FiloSottile/age/releases/download/$AGE_VERSION/age-$AGE_VERSION-linux-arm64.tar.gz"
  echo "$AGE_SHA256_ARM64  $tmp/age.tar.gz" | sha256sum -c -
  tar -xzf "$tmp/age.tar.gz" -C "$tmp"
  sudo install -m 755 "$tmp/age/age" /usr/local/bin/age
  rm -rf "$tmp"
fi

# Airflow's own secrets, generated once. Compose reads this .env; the pipeline's is the repo's.
if [ ! -f .env ]; then
  umask 077
  cat > .env <<EOF
AIRFLOW_UID=$(id -u)
POSTGRES_PASSWORD=$(openssl rand -hex 24)
FERNET_KEY=$(openssl rand -base64 32 | tr '+/' '-_')
JWT_SECRET=$(openssl rand -hex 32)
API_SECRET_KEY=$(openssl rand -hex 32)
EOF
  umask 022
fi

# The dashboards' address: the public IP as an sslip.io hostname (1.2.3.4 -> 1-2-3-4.sslip.io), which resolves
# to the IP, so Caddy can get a certificate without a domain. Set SITE_ADDRESS here to use your own domain.
grep -q '^SITE_ADDRESS=' .env || echo "SITE_ADDRESS=$(curl -fsS https://checkip.amazonaws.com | tr . -).sslip.io" >> .env

# Oracle Linux's own firewall, on top of the Oracle security list (infra/oracle/network.tf): let in the web.
if command -v firewall-cmd >/dev/null && ! sudo firewall-cmd --list-services | grep -qw https; then
  sudo firewall-cmd --permanent --add-service=http --add-service=https && sudo firewall-cmd --reload
fi

# The MCP server's sign-in for claude.ai: the OAuth client, the login password and the token signing key.
grep -q '^MCP_OAUTH_CLIENT_ID=' .env || cat >> .env <<EOF
MCP_OAUTH_CLIENT_ID=health-$(openssl rand -hex 8)
MCP_OAUTH_CLIENT_SECRET=$(openssl rand -hex 32)
MCP_LOGIN_PASSWORD=$(openssl rand -hex 24)
MCP_SIGNING_KEY=$(openssl rand -hex 32)
EOF

# The ntfy.sh topic for failure alerts: a long random name, since anyone who knows it can read it.
grep -q '^NTFY_TOPIC=' .env || echo "NTFY_TOPIC=health-airflow-$(openssl rand -hex 12)" >> .env

mkdir -p state/logs state/www
if [ ! -f state/passwords.json ]; then
  printf '{"admin": "%s"}\n' "$(openssl rand -hex 12)" > state/passwords.json
  chmod 600 state/passwords.json
fi

./service_env.sh
$DOCKER compose up -d --build

# The server's timers:
#   health-deploy, every 5 minutes: deploy.sh brings the server up to the production branch, which CI moves once
#     a commit on main has passed every check. Logs: journalctl -u health-deploy
#   health-backup, nightly: backup.sh, the encrypted backup. Logs: journalctl -u health-backup
for unit in health-deploy health-backup; do
  sudo cp "$unit.timer" /etc/systemd/system/
  sed -e "s|@USER@|$USER|" -e "s|@DIR@|$(pwd)|" "$unit.service" | sudo tee "/etc/systemd/system/$unit.service" >/dev/null
done
sudo systemctl daemon-reload
sudo systemctl enable --now health-deploy.timer health-backup.timer
echo
echo "Airflow is starting (the first start builds the pipeline's venv, a few minutes)."
echo "From the laptop:  ssh -L 8080:localhost:8080 $USER@<this server>   then open http://localhost:8080"
echo "Login: admin / $(sed 's/.*: "\(.*\)".*/\1/' state/passwords.json)"
echo "Dashboards (after the first dashboards run):  https://$(sed -n 's/^SITE_ADDRESS=//p' .env)"
echo "Cube API:  https://cube.$(sed -n 's/^SITE_ADDRESS=//p' .env)/cubejs-api/v1   (CUBE_API_URL on the laptop)"
echo "claude.ai connector:  https://mcp.$(sed -n 's/^SITE_ADDRESS=//p' .env)/mcp   with the MCP_* values in airflow/server/.env"
echo "Failure alerts: subscribe to this topic in the ntfy app:  $(sed -n 's/^NTFY_TOPIC=//p' .env)"
