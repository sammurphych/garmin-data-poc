#!/bin/sh
# Installs the operating system's security updates automatically, every day: dnf-automatic on Oracle Linux,
# unattended-upgrades on Ubuntu. Only security updates, so a routine package change can't break the server.
# install.sh runs this; it's safe to run again on its own.
#
# It never reboots. A kernel or glibc update only takes effect after one, so reboot by hand now and then:
#   sudo needs-restarting -r      (Oracle Linux: says whether a reboot is needed)
#   sudo reboot                   (the containers and the deploy timer come back by themselves)
# Logs: journalctl -u dnf-automatic   (Ubuntu: /var/log/unattended-upgrades/)
set -eu

if command -v dnf >/dev/null; then
  sudo dnf install -y dnf-automatic dnf-utils
  sudo tee /etc/dnf/automatic.conf >/dev/null <<'CONF'
# Written by garmin-data-poc/airflow/server/os_updates.sh.
[commands]
upgrade_type = security
random_sleep = 3600
download_updates = yes
apply_updates = yes
reboot = never

[emitters]
emit_via = stdio

[base]
debuglevel = 1
CONF
  sudo systemctl enable --now dnf-automatic.timer
  systemctl list-timers dnf-automatic.timer --no-pager
else
  sudo apt-get install -y unattended-upgrades
  # Ubuntu's default unattended-upgrades configuration already takes security updates only.
  echo 'APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Unattended-Upgrade "1";' | sudo tee /etc/apt/apt.conf.d/20auto-upgrades >/dev/null
  systemctl list-timers apt-daily-upgrade.timer --no-pager
fi
