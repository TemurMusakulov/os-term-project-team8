#!/bin/bash
# tests/policy_trace.sh - a trace that shows the scheduling policy
# (priority with aging) doing what the report claims. One worker with K = 1.
#
#   Part 1, priority: while a long job runs, three jobs wait: two with
#   priority 0, then one with priority 9. The priority 9 job runs first.
#   Part 2, aging: a priority 0 job waits 11 s (it gains 2 levels: 0 + 11/5);
#   then a priority 1 job arrives. The older job now has the higher effective
#   priority (2 > 1), so it runs first: a low priority job does not starve.
#
#     bash tests/policy_trace.sh        (the trace is in tests/logs/policy.out)

cd "$(dirname "$0")/.." || exit 1
PORT=${PORT:-5001}
C="./client 127.0.0.1 $PORT"
mkdir -p tests/logs
OUT=tests/logs/policy.out
make >/dev/null || exit 1
rm -f jobs.log
./server "$PORT" >"$OUT" 2>&1 & S=$!
sleep 0.3
./worker 127.0.0.1 "$PORT" 1 >/dev/null 2>&1 & W=$!
sleep 0.3

echo "== part 1: priority"
L=$($C submit "sleep 2" 10);     echo "submitted $L  sleep 2      priority 0 (runs at once)"
P1=$($C submit "echo p0-first" 10 0);  echo "submitted $P1  echo p0-first priority 0"
P2=$($C submit "echo p0-second" 10 0); echo "submitted $P2  echo p0-second priority 0"
P3=$($C submit "echo p9" 10 9);         echo "submitted $P3  echo p9      priority 9"
sleep 4

echo "== part 2: aging"
L2=$($C submit "sleep 12" 20);  echo "submitted $L2 sleep 12     priority 0 (runs at once)"
OLD=$($C submit "echo old-p0" 10 0); echo "submitted $OLD echo old-p0  priority 0"
sleep 11
NEW=$($C submit "echo new-p1" 10 1); echo "submitted $NEW echo new-p1  priority 1 (11 s later)"
sleep 3

kill -TERM $W $S; wait 2>/dev/null
echo "== the order in which the server sent jobs to the worker:"
grep -E "accepted|sent to worker" "$OUT"
