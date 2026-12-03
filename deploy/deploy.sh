#!/usr/bin/env bash
# deploy.sh — выкатка oclink на VDS.
# Переменные:
#   VDS        ssh-хост (по умолчанию vdsimg)
#   CF_TOKEN   Cloudflare API token с правами DNS + tunnels (для первого раза)
#   CF_ACCOUNT account id; CF_ZONE zone id sdevt.bond
#   CF_TUNNEL_TOKEN  токен туннеля (если туннель уже создан)
# Что делает:
#   1) собирает linux/win бинарники и копирует на VDS (/opt/oclink/bin, /srv/oclink/dl)
#   2) ставит systemd-юниты и перезапускает сервисы
#   3) если CF_TOKEN задан и туннеля "oclink" нет — создаёт туннель, ingress (rm/dl)
#      и DNS-записи, печатает токен туннеля для unit-файла
set -euo pipefail
cd "$(dirname "$0")/.."

VDS="${VDS:-vdsimg}"
AID="${CF_ACCOUNT:-a9630ecfa903ab87fd1b8c4ef03176d3}"
ZID="${CF_ZONE:-c07c63bf75a1b751372cb5d431ea0fc6}"

echo "== build"
CGO_ENABLED=0 GOOS=linux   GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o dist/oclink-linux-amd64 ./cmd/oclink
CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags "-s -w" -o dist/oclink-windows-amd64.exe ./cmd/oclink
cp oc/oclink.lua dist/oclink.lua

echo "== upload"
ssh "$VDS" 'mkdir -p /opt/oclink/bin /srv/oclink/dl /var/lib/oclink'
scp -q dist/oclink-linux-amd64 "$VDS:/opt/oclink/bin/oclink.new"
ssh "$VDS" 'systemctl stop oclink-hub oclink-dl 2>/dev/null || true; mv /opt/oclink/bin/oclink.new /opt/oclink/bin/oclink; chmod 755 /opt/oclink/bin/oclink'
scp -q dist/oclink.lua dist/oclink-windows-amd64.exe dist/oclink-linux-amd64 "$VDS:/srv/oclink/dl/"
scp -q deploy/oclink-hub.service deploy/oclink-dl.service "$VDS:/etc/systemd/system/"

echo "== tunnel"
if [ -n "${CF_TOKEN:-}" ]; then
  TID=$(curl -s -H "Authorization: Bearer $CF_TOKEN" \
    "https://api.cloudflare.com/client/v4/accounts/$AID/cfd_tunnel?is_deleted=false" |
    node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const d=JSON.parse(s);const t=(d.result||[]).find(x=>x.name==='oclink');console.log(t?t.id:'')})")
  if [ -z "$TID" ]; then
    echo "создаю туннель oclink"
    SEC=$(node -e "console.log(require('crypto').randomBytes(32).toString('base64'))")
    printf '{"name":"oclink","config_src":"cloudflare","tunnel_secret":"%s"}' "$SEC" > /tmp/oclink-tunnel.json
    TID=$(curl -s -X POST -H "Authorization: Bearer $CF_TOKEN" -H "Content-Type: application/json" \
      --data-binary @/tmp/oclink-tunnel.json \
      "https://api.cloudflare.com/client/v4/accounts/$AID/cfd_tunnel" |
      node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const d=JSON.parse(s);if(!d.success){console.error(JSON.stringify(d.errors));process.exit(1)}console.log(d.result.id);console.error('TUNNEL_TOKEN='+d.result.token)})")
  else
    echo "туннель уже есть: $TID"
  fi
  cat > /tmp/oclink-cfg.json <<EOF
{"config":{"ingress":[{"hostname":"rm.sdevt.bond","service":"http://127.0.0.1:7778"},{"hostname":"dl.sdevt.bond","service":"http://127.0.0.1:7780"},{"service":"http_status:404"}]}}
EOF
  curl -s -X PUT -H "Authorization: Bearer $CF_TOKEN" -H "Content-Type: application/json" \
    --data-binary @/tmp/oclink-cfg.json \
    "https://api.cloudflare.com/client/v4/accounts/$AID/cfd_tunnel/$TID/configurations" >/dev/null
  for name in rm dl; do
    printf '{"type":"CNAME","name":"%s.sdevt.bond","content":"%s.cfargotunnel.com","proxied":true,"ttl":1,"comment":"oclink"}' "$name" "$TID" > /tmp/oclink-dns.json
    curl -s -X POST -H "Authorization: Bearer $CF_TOKEN" -H "Content-Type: application/json" \
      --data-binary @/tmp/oclink-dns.json \
      "https://api.cloudflare.com/client/v4/zones/$ZID/dns_records" >/dev/null
  done
  if [ -n "${CF_TUNNEL_TOKEN:-}" ]; then
    printf '[Unit]\nDescription=oclink Cloudflare tunnel\nAfter=network-online.target\nWants=network-online.target\n\n[Service]\nType=simple\nExecStart=/usr/local/bin/cloudflared --no-autoupdate tunnel run --token %s\nRestart=always\nRestartSec=5\n\n[Install]\nWantedBy=multi-user.target\n' "$CF_TUNNEL_TOKEN" > /tmp/oclink-cloudflared.service
    scp -q /tmp/oclink-cloudflared.service "$VDS:/etc/systemd/system/"
  fi
fi
if [ -f deploy/oclink-cloudflared.service ]; then
  scp -q deploy/oclink-cloudflared.service "$VDS:/etc/systemd/system/"
fi

echo "== start"
ssh "$VDS" 'systemctl daemon-reload && systemctl enable oclink-hub oclink-dl oclink-cloudflared 2>/dev/null || true; systemctl restart oclink-hub oclink-dl; systemctl restart oclink-cloudflared 2>/dev/null || true; sleep 2; systemctl is-active oclink-hub oclink-dl oclink-cloudflared'

echo "== check"
curl -s -m 20 -o /dev/null -w "rm/healthz: %{http_code}\n" https://rm.sdevt.bond/healthz || true
curl -s -m 20 -o /dev/null -w "dl/oclink.lua: %{http_code}\n" https://dl.sdevt.bond/oclink.lua || true
