#!/usr/bin/env bash
set -euo pipefail
API="${API:-http://localhost:8000}"
KEY_A="demo-alpha-key-11111111"
KEY_B="demo-beta-key-22222222"
KEY_G="demo-gamma-key-33333333"

echo "== health =="
curl -sf "$API/health" | tee /tmp/ds-health.json
echo

echo "== 1) normal echo job =="
JOB=$(curl -sf -X POST "$API/jobs" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $KEY_A" \
  -d '{"type":"echo","payload":{"hello":"world"}}')
echo "$JOB"
JOB_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$JOB")
for i in $(seq 1 30); do
  STATUS=$(curl -sf -H "X-API-Key: $KEY_A" "$API/jobs/$JOB_ID" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
  [[ "$STATUS" == "succeeded" ]] && break
  sleep 0.5
done
echo "final status=$STATUS"

echo "== 2) kill worker mid-job (manual hint) =="
echo "Run: docker compose kill -s SIGKILL worker-1"
SLEEP_JOB=$(curl -sf -X POST "$API/jobs" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $KEY_A" \
  -d '{"type":"sleep","payload":{"seconds":20},"max_attempts":5}')
echo "$SLEEP_JOB"

echo "== 3) fairness sample (submit to A and G) =="
for i in $(seq 1 5); do
  curl -sf -X POST "$API/jobs" -H "Content-Type: application/json" -H "X-API-Key: $KEY_A" \
    -d "{\"type\":\"echo\",\"payload\":{\"i\":$i}}" >/dev/null
  curl -sf -X POST "$API/jobs" -H "Content-Type: application/json" -H "X-API-Key: $KEY_G" \
    -d "{\"type\":\"echo\",\"payload\":{\"i\":$i}}" >/dev/null
done
echo "submitted fairness batch"

echo "== 4) fail into DLQ then replay =="
FAIL=$(curl -sf -X POST "$API/jobs" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $KEY_B" \
  -d '{"type":"fail","payload":{"message":"demo"},"max_attempts":1}')
FAIL_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$FAIL")
for i in $(seq 1 40); do
  STATUS=$(curl -sf -H "X-API-Key: $KEY_B" "$API/jobs/$FAIL_ID" | python3 -c 'import json,sys; print(json.load(sys.stdin)["status"])')
  [[ "$STATUS" == "dead" ]] && break
  sleep 0.5
done
echo "dlq status=$STATUS"
curl -sf -X POST -H "X-API-Key: $KEY_B" "$API/dlq/$FAIL_ID/replay"
echo

echo "== 5) workflow with failing parent (cancel cascade) =="
curl -sf -X POST "$API/workflows" \
  -H "Content-Type: application/json" \
  -H "X-API-Key: $KEY_A" \
  -d '{
    "jobs": [
      {"key":"root","type":"fail","payload":{"permanent":true},"max_attempts":1},
      {"key":"child","type":"echo","payload":{},"depends_on":["root"],"on_parent_failure":"cancel"}
    ]
  }'
echo
echo "Demo script finished."
