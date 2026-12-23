#!/bin/bash
# tests/rows.sh - runs rows 1 to 13 (Details 1 §5.4 and Details 2 §4) unattended,
# on one machine over 127.0.0.1, from the root of the repository:
#
#     bash tests/rows.sh
#
# Prints PASS or FAIL for every row and exits with the number of failed rows.
# It deletes jobs.log and out/ first, and stops any server/worker it started.

cd "$(dirname "$0")/.." || exit 1
PORT=${PORT:-5000}
C="./client 127.0.0.1 $PORT"
LOG=tests/logs
mkdir -p "$LOG"
FAILED=0
SERVER=""
WORKER=""

lt2()  { awk -v a="$1" -v b="$2" 'BEGIN { exit !(b - a < 2) }'; }
secs() { awk -v a="$1" -v b="$2" 'BEGIN { printf "%.2f", b - a }'; }
pass() { echo "PASS row $1: $2"; }
fail() { echo "FAIL row $1: $2"; FAILED=$((FAILED + 1)); }

start_server() {
    local before; before=$(grep -c "listening on port $PORT" "$LOG/server.out" 2>/dev/null)
    ./server "$PORT" >>"$LOG/server.out" 2>&1 &
    SERVER=$!
    for _ in $(seq 40); do [ "$(grep -c "listening on port $PORT" "$LOG/server.out")" -gt "${before:-0}" ] && break; sleep 0.05; done
}
start_worker() {   # $1 = K
    ./worker 127.0.0.1 "$PORT" "$1" >>"$LOG/worker.out" 2>&1 &
    WORKER=$!
    sleep 0.3
}
cleanup() {
    kill -TERM $WORKER $SERVER 2>/dev/null
    wait 2>/dev/null
}
trap cleanup EXIT

# The job's status line, waiting up to $2 seconds for it to equal $3.
wait_status() {
    local id=$1 secs=$2 want=$3 got
    for _ in $(seq $((secs * 10))); do
        got=$($C status "$id")
        [ "$got" = "$want" ] && return 0
        sleep 0.1
    done
    echo "    $id: wanted '$want', last status '$got'"
    return 1
}

rm -f jobs.log "$LOG"/*.out
rm -rf out

# ---- row 1
make >/dev/null 2>"$LOG/make.err"
if [ -x server ] && [ -x worker ] && [ -x client ]; then
    start_server
    start_worker 1
    if grep -q "^server: listening on port $PORT" "$LOG/server.out" &&
       grep -q "^worker: connected to 127.0.0.1:$PORT, K=1" "$LOG/worker.out"; then
        pass 1 "three executables, both start lines printed"
    else
        fail 1 "start lines missing"
    fi
else
    fail 1 "make did not produce server worker client"
    exit 13
fi

# ---- row 2
id=$($C submit "echo hello" 10); rc=$?
sleep 2
st=$($C status "$id")
out=$($C fetch "$id")
if [ $rc = 0 ] && [[ $id =~ ^T[0-9]+-[0-9]+$ ]] && [ "$st" = "$id DONE 0" ] && [ "$out" = "hello" ]; then
    pass 2 "$id; $st; $out"
else
    fail 2 "id='$id' rc=$rc status='$st' fetch='$out'"
fi

# ---- row 3
a=$($C submit "exit 3" 10); b=$($C submit "ls /nonexistent" 10)
if wait_status "$a" 4 "$a DONE 3" && wait_status "$b" 4 "$b DONE 2" &&
   $C fetch "$b" | grep -q "No such file"; then
    pass 3 "DONE 3; DONE 2; output contains 'No such file'"
else
    fail 3 "exit codes or output wrong"
fi

# ---- row 4
id=$($C submit "sleep 100" 2)
sleep 4
st=$($C status "$id")
if [ "$st" = "$id KILLED TIMEOUT" ] && ! pgrep -xf "sleep 100" >/dev/null; then
    pass 4 "$st; pgrep finds nothing"
else
    fail 4 "status='$st' pgrep=$(pgrep -xf 'sleep 100' | tr '\n' ' ')"
fi

# ---- row 5
id=$($C submit "sleep 30" 60)
sleep 1
s1=$($C status "$id"); s2=$($C cancel "$id"); rc=$?; sleep 0.2; s3=$($C status "$id")
if [ "$s1" = "$id RUNNING" ] && [ "$s2" = "$id CANCELLED" ] && [ $rc = 0 ] &&
   [ "$s3" = "$id CANCELLED" ] && ! pgrep -xf "sleep 30" >/dev/null; then
    pass 5 "RUNNING; CANCELLED; CANCELLED; nothing running"
else
    fail 5 "'$s1' '$s2' (rc $rc) '$s3' pgrep=$(pgrep -xf 'sleep 30' | tr '\n' ' ')"
fi

# ---- row 6 (the worker has K = 1)
ids=""
for _ in 1 2 3; do ids="$ids $($C submit "sleep 3" 10)"; done
max=0; alldone=0
for _ in $(seq 24); do
    n=$(pgrep -xfc "sleep 3"); [ "$n" -gt "$max" ] && max=$n
    d=0; for i in $ids; do [ "$($C status "$i")" = "$i DONE 0" ] && d=$((d + 1)); done
    [ $d = 3 ] && { alldone=1; break; }
    sleep 0.5
done
if [ $max -le 1 ] && [ $alldone = 1 ]; then
    pass 6 "never more than $max running; all three DONE 0 within 12 s"
else
    fail 6 "max running $max, all done: $alldone"
fi

# ---- row 7
t0=$(date +%s.%N)
for i in $(seq 8); do $C submit "sleep 2" 10 >"$LOG/row7.$i" & done
wait $(jobs -p | grep -v -e "^$SERVER$" -e "^$WORKER$") 2>/dev/null
t1=$(date +%s.%N)
ids=$(cat "$LOG"/row7.* | sort -u)
nids=$(echo "$ids" | grep -c "^T")
ok=1
for i in $ids; do wait_status "$i" 25 "$i DONE 0" >/dev/null || ok=0; done
if [ "$nids" = 8 ] && lt2 "$t0" "$t1" && [ $ok = 1 ]; then
    pass 7 "eight different ids in $(secs "$t0" "$t1") s; all eight DONE 0"
else
    fail 7 "ids=$nids ok=$ok"
fi
rm -f "$LOG"/row7.*

# ---- row 8
sleep 100 | nc 127.0.0.1 "$PORT" >/dev/null &
NC=$!
sleep 0.3
t0=$(date +%s.%N)
id=$(timeout 3 $C submit "echo x" 10)
t1=$(date +%s.%N)
kill $NC 2>/dev/null; pkill -xf "sleep 100" 2>/dev/null
if [[ $id =~ ^T[0-9]+-[0-9]+$ ]] && lt2 "$t0" "$t1"; then
    pass 8 "silent nc connected; submit got $id in $(secs "$t0" "$t1") s"
else
    fail 8 "id='$id'"
fi

# ---- row 9
st=$($C status T12-99999); rc=$?
if [ "$st" = "T12-99999 UNKNOWN" ] && [ $rc = 2 ]; then
    pass 9 "$st, exit code 2"
else
    fail 9 "'$st' exit $rc"
fi

# ---- row 10
sleep 1
z=$(ps -o pid,ppid,stat,comm --ppid "$WORKER" | awk 'NR > 1 && $3 ~ /Z/')
if [ -z "$z" ]; then pass 10 "no zombie children of the worker"; else fail 10 "zombies: $z"; fi

# ---- row 11
sfd0=$(ls /proc/$SERVER/fd | wc -l); wfd0=$(ls /proc/$WORKER/fd | wc -l)
for _ in $(seq 100); do last=$($C submit "echo hi" 10); done
wait_status "$last" 30 "$last DONE 0" >/dev/null
sleep 0.5
sfd1=$(ls /proc/$SERVER/fd | wc -l); wfd1=$(ls /proc/$WORKER/fd | wc -l)
if [ "$sfd0" = "$sfd1" ] && [ "$wfd0" = "$wfd1" ]; then
    pass 11 "descriptors server $sfd0 -> $sfd1, worker $wfd0 -> $wfd1"
else
    fail 11 "server $sfd0 -> $sfd1, worker $wfd0 -> $wfd1"
fi

# ---- row 12
id=$($C submit "sleep 30" 60)
sleep 1
kill -TERM "$WORKER"
sleep 2
st=$($C status "$id")
wgone=1; kill -0 "$WORKER" 2>/dev/null && wgone=0
z=$(ps -o stat= --ppid "$WORKER" 2>/dev/null | grep Z)
kill -TERM "$SERVER"
t0=$(date +%s.%N)
wait "$SERVER" 2>/dev/null
t1=$(date +%s.%N)
start_server
if [ "$st" = "$id KILLED SIGNAL 9" ] && ! pgrep -xf "sleep 30" >/dev/null && [ $wgone = 1 ] && [ -z "$z" ] &&
   lt2 "$t0" "$t1" && kill -0 "$SERVER" 2>/dev/null &&
   ! grep -q "Address already in use" "$LOG/server.out"; then
    pass 12 "$st; worker exited, no zombies; server exited in $(secs "$t0" "$t1") s; new server started"
else
    fail 12 "status='$st' worker gone=$wgone server alive=$(kill -0 $SERVER 2>/dev/null && echo yes)"
fi
kill -TERM "$SERVER"; wait "$SERVER" 2>/dev/null

# ---- row 13
rm -f jobs.log
start_server
start_worker 1
A=$($C submit "echo a" 10)
sleep 2
B=$($C submit "sleep 4" 20)
C2=$($C submit "echo c" 10)
sleep 1
kill -9 "$SERVER"; kill -TERM "$WORKER"
wait "$SERVER" "$WORKER" 2>/dev/null
start_server
start_worker 1
sleep 12
sa=$($C status "$A"); sb=$($C status "$B"); sc=$($C status "$C2")
fa=$($C fetch "$A"); fc=$($C fetch "$C2")
D=$($C submit "echo d" 10)
if [ "$sa" = "$A DONE 0" ] && [ "$sb" = "$B DONE 0" ] && [ "$sc" = "$C2 DONE 0" ] &&
   [ "$fa" = a ] && [ "$fc" = c ] && [[ $D =~ ^T[0-9]+-[0-9]+$ ]] &&
   [ "$D" != "$A" ] && [ "$D" != "$B" ] && [ "$D" != "$C2" ]; then
    pass 13 "$sa · $sb · $sc; $fa; $fc; D=$D"
else
    fail 13 "'$sa' '$sb' '$sc' fetch '$fa' '$fc' D=$D"
fi

echo "---- $((13 - FAILED)) of 13 rows passed"
exit $FAILED
