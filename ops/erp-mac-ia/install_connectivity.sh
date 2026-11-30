#!/usr/bin/env bash
set -euo pipefail
test "$(id -u)" = 0
repo=/opt/pastelerias-erp
cd "$repo"
test -z "$(git status --porcelain)"
test -r /etc/pastelerias-local-router/ssh_config
test -r /etc/erp-mac-ia-watchdog/telegram.json
test -r /usr/local/libexec/erp-mac-ia-watchdog/vigilar_revision.py
units=(pastelerias-mac-ia-connectivity.service pastelerias-mac-ia-connectivity.timer)
systemd-analyze verify "${units[@]/#/ops/erp-mac-ia/}"
for unit in "${units[@]}"; do
  install -m 644 "ops/erp-mac-ia/$unit" /etc/systemd/system/
done
systemctl daemon-reload
systemctl start pastelerias-mac-ia-connectivity.service
systemctl enable --now pastelerias-mac-ia-connectivity.timer
