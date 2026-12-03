#!/usr/bin/env bash
# install-vds.sh — развернуть rm+dl на чистой VDS по IP (без домена и Cloudflare).
#
#   scp oclink-src.zip root@ВАШ_IP:/root/ && ssh root@ВАШ_IP
#   unzip oclink-src.zip && cd oclink-src && bash deploy/install-vds.sh
#
# Переменные (необязательно):
#   HUB_PORT=7778  DL_PORT=7780  DIR=/opt/oclink  DL_DIR=/srv/oclink/dl
set -euo pipefail
HUB_PORT="${HUB_PORT:-7778}"
DL_PORT="${DL_PORT:-7780}"
DIR="${DIR:-/opt/oclink}"
DL_DIR="${DL_DIR:-/srv/oclink/dl}"
STATE="${STATE:-/var/lib/oclink}"

[ "$(id -u)" = 0 ] || { echo "запускать от root" >&2; exit 1; }
cd "$(dirname "$0")/.."
[ -x bin/oclink-linux-amd64 ] || { echo "нет bin/oclink-linux-amd64 (распакуйте архив целиком)" >&2; exit 1; }

echo "== файлы"
mkdir -p "$DIR/bin" "$DL_DIR" "$STATE"
install -m 755 bin/oclink-linux-amd64 "$DIR/bin/oclink"
install -m 644 bin/oclink.lua "$DL_DIR/oclink.lua"
[ -f bin/oclink-windows-amd64.exe ] && install -m 644 bin/oclink-windows-amd64.exe "$DL_DIR/"

echo "== systemd"
cat >/etc/systemd/system/oclink-hub.service <<EOF
[Unit]
Description=oclink hub (rm) - bridge for OpenComputers agents
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=$DIR/bin/oclink hub --listen 0.0.0.0:$HUB_PORT --state $STATE
Restart=always
RestartSec=3
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
EOF
cat >/etc/systemd/system/oclink-dl.service <<EOF
[Unit]
Description=oclink dl - static files for OpenComputers
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=$DIR/bin/oclink dl --listen 0.0.0.0:$DL_PORT --dir $DL_DIR
Restart=always
RestartSec=3
NoNewPrivileges=true

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now oclink-hub oclink-dl

echo "== фаервол"
if command -v ufw >/dev/null 2>&1 && ufw status 2>/dev/null | grep -q "Status: active"; then
  ufw allow "$HUB_PORT"/tcp >/dev/null; ufw allow "$DL_PORT"/tcp >/dev/null
fi
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active firewalld >/dev/null 2>&1; then
  firewall-cmd --add-port="$HUB_PORT"/tcp --permanent >/dev/null
  firewall-cmd --add-port="$DL_PORT"/tcp --permanent >/dev/null
  firewall-cmd --reload >/dev/null
fi

IP=$(curl -s -m 10 https://api.ipify.org 2>/dev/null || true)
if [ -z "$IP" ]; then IP=$(hostname -I 2>/dev/null | awk '{print $1}'); fi
if [ -z "$IP" ]; then IP="ВАШ_IP"; fi

echo
echo "=============================================================="
echo " хаб:  http://$IP:$HUB_PORT      (клиент: --hub http://$IP:$HUB_PORT)"
echo " dl:   http://$IP:$DL_PORT"
echo " проверка: curl http://$IP:$HUB_PORT/healthz"
echo
echo " установка на комп OpenComputers (одна строка в его терминале):"
echo "   wget -fq http://$IP:$DL_PORT/oclink.lua oclink.lua ; oclink.lua <токен> http://$IP:$HUB_PORT"
echo
echo " клиент на ПК:"
echo "   oclink --hub http://$IP:$HUB_PORT ls <токен>"
echo "   oclink --hub http://$IP:$HUB_PORT attach <токен> <uid>"
echo "=============================================================="
