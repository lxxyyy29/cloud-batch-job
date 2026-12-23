#!/bin/bash
# ops-pilot cloud test type7: deploy cloud-batch-job (scheduled batch)
# on VM, replace type6 on 8080. Run on VM from the cloned repo dir.
# Token generated on VM, never printed. Old types stopped, kept for rollback.
set -e
SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
sudo mkdir -p /opt/cloud-batch-job
sudo cp "$SRC_DIR/app.py" /opt/cloud-batch-job/app.py
sudo cp "$SRC_DIR/README.md" /opt/cloud-batch-job/README.md
if [ ! -s /opt/cloud-batch-job/token.env ]; then
  TOKEN=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
  printf 'TEST_TOKEN=%s\n' "$TOKEN" | sudo tee /opt/cloud-batch-job/token.env >/dev/null
  unset TOKEN
fi
sudo chmod 600 /opt/cloud-batch-job/token.env
sudo tee /etc/systemd/system/cloud-batch-job.service >/dev/null <<'EOF_UNIT'
[Unit]
Description=cloud-batch-job (ops-pilot cloud test type7, scheduled batch)
After=network.target

[Service]
EnvironmentFile=/opt/cloud-batch-job/token.env
Environment=PORT=8080
Environment=BATCH_DB=/opt/cloud-batch-job/batch.db
ExecStart=/usr/bin/python3 /opt/cloud-batch-job/app.py
Restart=on-failure
RestartSec=2

[Install]
WantedBy=multi-user.target
EOF_UNIT
# stop previous types (keep files/units/images for rollback)
sudo docker stop cloud-go-api 2>/dev/null || true
for svc in cloud-queue-worker cloud-php-api cloud-node-api cloud-java-api cloud-py-api; do
  sudo systemctl stop "$svc" 2>/dev/null || true
  sudo systemctl disable "$svc" 2>/dev/null || true
done
sudo systemctl daemon-reload
sudo systemctl enable --now cloud-batch-job
sleep 8
systemctl is-active cloud-batch-job
TOKEN=$(sudo sed -n 's/^TEST_TOKEN=//p' /opt/cloud-batch-job/token.env)
echo "-- health"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- schedule"; curl -s http://127.0.0.1:8080/api/schedule; echo
echo "-- runs"; curl -s http://127.0.0.1:8080/api/runs; echo
echo "-- orders"; curl -s http://127.0.0.1:8080/api/orders | head -c 300; echo
echo "-- metrics"; curl -s http://127.0.0.1:8080/metrics | grep -E 'fault_enabled|batch_|^up'
echo "-- logs no token"; curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/logs
echo "-- fault no token"; curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/fault/on
echo "-- trigger no token"; curl -s -o /dev/null -w '%{http_code}\n' -X POST http://127.0.0.1:8080/api/runs/trigger
echo "-- fault on (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/fault/on; echo
echo "-- trigger in fault (token)"; curl -s -X POST -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/api/runs/trigger; echo
echo "-- health in fault"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- metrics fault/batch"; curl -s http://127.0.0.1:8080/metrics | grep -E 'fault_enabled|batch_failures|batch_consecutive|batch_last_success'
echo "-- logs batch stack (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/logs | grep -A 6 "batch traceback" | head -8
echo "-- fault off (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/fault/off; echo
echo "-- health after fault off, before next success (expect 503)"; curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/health
echo "-- trigger recovery (token)"; curl -s -X POST -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/api/runs/trigger; echo
echo "-- health recovered"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- restart self-heal"; sudo systemctl restart cloud-batch-job; sleep 8; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
unset TOKEN
echo "DEPLOY_OK cloud-batch-job"
