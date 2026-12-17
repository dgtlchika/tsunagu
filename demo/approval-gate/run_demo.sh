#!/usr/bin/env bash
# tsunagu approval-gate demo driver (this is what asciinema records).
# Real server (repo: v2/queue_server_v2.py) + onboarding-kit worker,
# dry-run only: production DB copy + port 8899. Production is never touched.
set -u
cd /tmp/tsunagu-demo

BASE=http://127.0.0.1:8899
WT=demo-worker-token
AT=demo-admin-token

export QUEUE_DB=/tmp/tsunagu-demo/queue.db
export QUEUE_PORT=8899
export QUEUE_TOKEN=$WT
export QUEUE_ADMIN_TOKEN=$AT
export QUEUE_WRITE_GUARD=1
export CLAIM_TIMEOUT_SEC=8
export QUEUE_WORKERS="demo-publisher=publish"
export QUEUE_IDEMPOTENCY=warn

export TSUNAGU_SERVER_URL=$BASE
export TSUNAGU_TOKEN=$WT
export TSUNAGU_WORKER_NAME=demo-publisher
export TSUNAGU_POLL_SEC=1
export TSUNAGU_HEARTBEAT_SEC=5
export TSUNAGU_DEMO_SINK=/tmp/tsunagu-demo/posted.log

SPID=""
WPID=""
rm -f posted.log server.log worker.log

say()  { printf '\n\033[1;36m### %s\033[0m\n' "$*"; sleep 1.2; }
note() { printf '\033[0;33m# %s\033[0m\n' "$*"; sleep 0.4; }
cmd()  { printf '\033[0;32m$ %s\033[0m\n' "$*"; sleep 0.8; }
job()  { curl -s -H "Authorization: Bearer $WT" "$BASE/jobs/$1" | jq -c '{id, kind, status, side_effect, last_error}'; }

cleanup() { kill $SPID $WPID 2>/dev/null || true; }
trap cleanup EXIT

clear
printf '\033[1m==============================================================\033[0m\n'
printf '\033[1m  tsunagu approval gate demo\033[0m\n'
printf '\033[1m==============================================================\033[0m\n'
note "real server/worker code from the repo, running in a dry-run sandbox"
note "DB = a copy of production, port 8899. production is never touched"
note "no real accounts: a 'publish' lands in a local log file instead"
sleep 1.8

say "1. start the server (write guard ON)"
cmd "QUEUE_WRITE_GUARD=1 CLAIM_TIMEOUT_SEC=8 python3 queue_server_v2.py &"
python3 repo/queue_server_v2.py > server.log 2>&1 &
SPID=$!
sleep 1
cmd "curl /health"
curl -s "$BASE/health" | jq -c '{ok, counts}'
note "the production copy carries its real history: 38,027 done jobs"
sleep 1.2

say "2. submit two WRITE jobs (outward-facing 'publish' jobs)"
cmd "POST /jobs  kind=publish side_effect=write  draft A"
A=$(curl -s -X POST -H "Authorization: Bearer $WT" -H 'Content-Type: application/json' -d '{"kind":"publish","side_effect":"write","idempotency_key":"demo-gate-a","payload":{"text":"draft A: a post introducing the tsunagu approval gate"}}' "$BASE/jobs" | jq -r '.id')
echo "-> job $A"
cmd "POST /jobs  kind=publish side_effect=write  draft B"
B=$(curl -s -X POST -H "Authorization: Bearer $WT" -H 'Content-Type: application/json' -d '{"kind":"publish","side_effect":"write","idempotency_key":"demo-gate-b","payload":{"text":"draft B: a post that will never be approved"}}' "$BASE/jobs" | jq -r '.id')
echo "-> job $B"
job "$A"
sleep 1.2

say "3. a worker claims both jobs, then goes silent"
note "nobody knows whether the posts went out or not - the dangerous state"
cmd "python3 silent_claimer.py 2"
python3 silent_claimer.py 2
job "$A"
sleep 1.2

say "4. the write guard parks them in HOLD (no auto re-run)"
note "CLAIM_TIMEOUT_SEC=8 here for the demo (production: 600s)"
cmd "(start the publisher worker; its polls trigger the server's stale-claim sweep)"
python3 demo_worker.py > worker.log 2>&1 &
WPID=$!
sleep 1.8
python3 wait_status.py "$A" hold 30 || true
cmd "GET /jobs/$A"
job "$A"
cmd "GET /jobs/$B"
job "$B"
note "the worker is alive and polling, but HOLD jobs are never handed to it"
cmd "tail -1 worker.log"
tail -1 worker.log
sleep 1.2

say "5. a worker cannot release its own job (approval is human-only)"
cmd "POST /jobs/$A/requeue  with the WORKER token"
curl -s -X POST -H "Authorization: Bearer $WT" -H 'Content-Type: application/json' -d '{"actor":"demo-publisher","reason":"self approve"}' "$BASE/jobs/$A/requeue" | jq -c '.'
note "401: the admin token is required. workers hold no key to the gate"
sleep 1.2

say "6. a human approves, with name + reason on record"
cmd "POST /jobs/$A/requeue  {actor: owner, reason: reviewed draft A, OK to publish}"
curl -s -X POST -H "Authorization: Bearer $AT" -H 'Content-Type: application/json' -d '{"actor":"owner","reason":"reviewed draft A, OK to publish"}' "$BASE/jobs/$A/requeue" | jq -c '.'
cmd "requeue_log (the audit trail)"
python3 show_requeue_log.py "$A"
sleep 1.2

say "7. only the approved job runs"
python3 wait_status.py "$A" done 20 || true
cmd "GET /jobs/$A"
curl -s -H "Authorization: Bearer $WT" "$BASE/jobs/$A" | jq -c '{id, status, result}'
cmd "cat posted.log (the dry-run publish destination)"
cat posted.log
sleep 1.2

say "8. the unapproved job stays parked"
cmd "GET /jobs/$B"
job "$B"
printf '\n\033[1mNothing goes out unless a human lets it through.\033[0m\n'
note "tsunagu approval gate: open at the entrance, strict at the exit"
sleep 2.5
