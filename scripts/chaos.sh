#!/usr/bin/env bash
# Chaos demo: load the system, SIGKILL a worker mid-batch, verify nothing was lost
# or double-applied. Requires the docker compose stack to be running.
set -euo pipefail

N=${N:-300}
DUPES=${DUPES:-30}
API=${API:-http://localhost:8080}

stats() { curl -fsS "$API/v1/stats"; }
field() { grep -o "\"$1\":[0-9]*" | head -1 | cut -d: -f2; }

echo "==> baseline: $(stats)"
base_count=$(stats | field count); base_count=${base_count:-0}

echo "==> enqueueing $N payments (+$DUPES duplicate requests, 20% transient failures, 500ms each)"
docker compose run --rm --no-deps --entrypoint /usr/local/bin/loadgen api \
  -api http://api:8080 -n "$N" -dupes "$DUPES" -type payment.capture -fail-rate 0.2 -sleep-ms 500

sleep 2
echo "==> SIGKILL worker-1 while it has jobs in flight"
docker compose kill -s SIGKILL worker-1

echo "==> waiting for worker-2 to drain the queue and reclaim worker-1's jobs..."
for i in $(seq 1 180); do
  s=$(stats)
  ready=$(echo "$s" | field ready); pending=$(echo "$s" | field pending); delayed=$(echo "$s" | field delayed)
  printf '\r    ready=%-5s pending=%-5s delayed=%-5s' "$ready" "$pending" "$delayed"
  if [ "$ready" = 0 ] && [ "$pending" = 0 ] && [ "$delayed" = 0 ]; then break; fi
  sleep 1
done
echo

s=$(stats)
count=$(echo "$s" | field count); dead=$(echo "$s" | field dead)
applied=$((count - base_count))
echo "==> final: $s"
echo "    unique payments enqueued : $N"
echo "    applied to ledger        : $applied"
echo "    dead-lettered (total)    : $dead"
if [ "$applied" -le "$N" ] && [ $((applied + dead)) -ge "$N" ]; then
  echo "PASS: no payment lost, none applied twice (duplicates + crash were deduplicated)"
else
  echo "FAIL: ledger does not add up"; exit 1
fi
echo "==> reclaimed jobs reported by worker-2:"
curl -fsS localhost:9103/metrics | grep '^jobs_reclaimed_total' || true

echo "==> restarting worker-1"
docker compose start worker-1
