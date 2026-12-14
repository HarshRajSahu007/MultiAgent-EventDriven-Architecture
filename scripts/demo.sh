#!/usr/bin/env bash
# Try the system end to end (after `docker compose up --build -d`).
set -euo pipefail
API=${API:-http://localhost:8001}
json() { python3 -c "import sys,json; print(json.load(sys.stdin)['$1'])"; }

echo "1) Get a development token"
TOKEN=$(curl -s "$API/dev/token?user=alice&tenant=acme" | json access_token)

echo "2) Submit a request (the Idempotency-Key makes retries safe)"
RESPONSE=$(curl -s -X POST "$API/requests" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-$(date +%s)" \
  -d '{"prompt": "Explain how Kafka and RabbitMQ differ for an agent system."}')
echo "$RESPONSE"
ID=$(echo "$RESPONSE" | json correlation_id)

echo "3) Watch it progress (Server-Sent Events, closes when finished)"
curl -s -N -H "Authorization: Bearer $TOKEN" "$API/requests/$ID/events"

echo
echo "4) Final state"
curl -s -H "Authorization: Bearer $TOKEN" "$API/requests/$ID"
echo
