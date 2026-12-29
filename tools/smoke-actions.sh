#!/bin/sh
# Checks the actions that change a cluster, and that nothing else does, and that the cause of a
# problem is found, for which it breaks the cluster. It starts a cluster
# of its own and takes no address, so that it can never act on a real one.
#
# usage: tools/smoke-actions.sh <flinktop binary> <flink image>
#
# Needs docker, tmux, python3, and a host that reaches containers by address, as Linux does.
set -eu

binary=$1
image=$2
name="flinktop-actions-$$"
session=$name
work=$(mktemp -d)
log=$work/requests
lose=$work/lose
: > "$log"

clean_up() {
    tmux kill-session -t "$session" 2>/dev/null || true
    [ -z "${recorder:-}" ] || kill "$recorder" 2>/dev/null || true
    docker rm -f "$name-jobmanager" "$name-taskmanager" >/dev/null 2>&1 || true
    docker volume rm "$name-savepoints" >/dev/null 2>&1 || true
    rm -f "${work:?}/requests" "${work:?}/lose" "${work:?}/port"
    rmdir "$work" 2>/dev/null || true
}
trap clean_up EXIT
# Not every sh runs the EXIT trap when a signal ends it.
trap 'exit 1' INT TERM HUP

screen() { tmux capture-pane -p -t "$session"; }

fail() {
    echo "FAIL $1"
    screen || true
    grep -v '^GET ' "$log" || true
    exit 1
}

press() {
    for key in "$@"; do
        tmux send-keys -t "$session" "$key"
        sleep 0.2
    done
}

expect() {
    tries=0
    until screen | grep -Eq "$2"; do
        tries=$((tries + 1))
        [ "$tries" -lt 120 ] || fail "$1: no match for: $2"
        sleep 0.5
    done
    echo "ok   $1"
}

# Requests that are not GET, since the start.
expect_changes() {
    count=$(grep -vc '^GET ' "$log" || true)
    [ "$count" = "$2" ] || fail "$1: $count requests could change the cluster, not $2"
    echo "ok   $1"
}

start_flinktop() {
    tmux kill-session -t "$session" 2>/dev/null || true
    # tmux joins the arguments into one shell command.
    tmux -u new-session -d -s "$session" -x 100 -y 40 \
        "$binary --url http://127.0.0.1:$port --interval 1 $*; echo HAS QUIT; sleep 60"
    expect "jobs${1:+ with $1}" 'RUNNING +State machine job'
    press Enter
    expect "job" 'Vertices \('
}

open_question() {
    press x
    expect "menu" 'It asks before it sends'
    press Enter
    expect "question" 'Type yes and enter'
    # It ignores keys for half a second.
    sleep 0.7
}

# The keys that send a checkpoint, without looking at the screen.
send_blindly() {
    press x Enter
    sleep 2
    press y e s Enter
    sleep 2
}

# Both have to reach the savepoints, and Flink's image runs as a user of its own.
docker volume create "$name-savepoints" >/dev/null
docker run --rm --user 0 -v "$name-savepoints:/savepoints" --entrypoint chmod "$image" \
    777 /savepoints
submit() {
    docker exec "$name-jobmanager" ./bin/flink run -d examples/streaming/StateMachineExample.jar \
        2>/dev/null | grep -Eo '[0-9a-f]{32}' | tail -1
}

# Starts a cluster with one more line of configuration, and a job on it.
start_cluster() {
    docker run -d --name "$name-jobmanager" -v "$name-savepoints:/savepoints" "$image" sh -c \
        'export FLINK_PROPERTIES="jobmanager.rpc.address: $(hostname -i)
execution.checkpointing.savepoint-dir: file:///savepoints
execution.checkpointing.dir: file:///savepoints/checkpoints
'"$1"'"; exec /docker-entrypoint.sh jobmanager' >/dev/null
    address=$(docker inspect -f '{{.NetworkSettings.IPAddress}}' "$name-jobmanager" 2>/dev/null || true)
    [ -n "$address" ] || address=$(docker inspect \
        -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$name-jobmanager")
    docker run -d --name "$name-taskmanager" -v "$name-savepoints:/savepoints" \
        -e FLINK_PROPERTIES="jobmanager.rpc.address: $address
taskmanager.numberOfTaskSlots: 2" "$image" taskmanager >/dev/null
    tries=0
    until docker logs "$name-jobmanager" 2>&1 | grep -q 'Registering TaskManager'; do
        tries=$((tries + 1))
        [ "$tries" -lt 60 ] || fail "the TaskManager did not register"
        sleep 1
    done
    job=$(submit)
    # Another network could have a machine at the address of the container.
    python3 -c 'import sys, urllib.request as u; u.urlopen(f"http://{sys.argv[1]}:8081/jobs/{sys.argv[2]}")' \
        "$address" "${job:?}" || fail "$address is not the cluster this script started"

    python3 "$(dirname "$0")/record-requests.py" "$address:8081" "$log" "$lose" > "$work/port" &
    recorder=$!
    tries=0
    until [ -s "$work/port" ]; do
        tries=$((tries + 1))
        [ "$tries" -lt 50 ] || fail "the recorder did not start"
        sleep 0.1
    done
    port=$(cat "$work/port")
}

start_cluster 'jobmanager.scheduler: default'
start_flinktop
send_blindly
for section in 2 3 4 5 1; do
    press "$section" x Enter y e s Enter Escape Enter
done
keys='a b c d e f g h i j k l m n o p r s t u v w x y z Enter Tab Up Down Right [ ] G PageDown'
# From the job, then from the cluster, then from the logs of a node.
for start in '' 'Escape Escape Tab' 'Enter'; do
    # shellcheck disable=SC2086
    press $start $keys
done
screen | grep -q 'HAS QUIT' && start_flinktop
if screen | grep -q 'ACTIONS ON\|x actions'; then fail "actions are offered without the flag"; fi
expect_changes "nothing is sent without the flag" 0

start_flinktop --allow-actions
expect "the header says so" 'ACTIONS ON'
press Escape
sleep 0.5
press x
sleep 0.5
if screen | grep -q 'It asks before'; then fail "the list of jobs offers actions"; fi
expect "the header says so in the list too" "ACTIONS ON +http://127.0.0.1:$port"
press Enter
expect "job" 'Vertices \('
open_question
press n o Enter
expect "another word is refused" 'That does not match'
press Escape
open_question
printf 'yes\n' | tmux load-buffer -b "$session" -
tmux paste-buffer -p -d -b "$session" -t "$session"
sleep 0.5
expect "pasted text is ignored" 'Type yes and enter to send: _'
# As on Windows, where nothing marks pasted text.
printf 'yes\n' | tmux load-buffer -b "$session" -
tmux paste-buffer -d -b "$session" -t "$session"
expect "nor is unmarked pasted text" 'Several keys arrived at once'
press y e s
tmux resize-window -t "$session" -x 100 -y 12
expect "a small terminal takes no answer" 'Enlarge it to go on'
press Enter
tmux resize-window -t "$session" -x 100 -y 40
expect "the answer starts over" 'Type yes and enter to send: _'
press Escape
sleep 1
expect_changes "nothing is sent without a full confirmation" 0

# The same keys as without the flag, so that those did prove something.
send_blindly
expect "checkpoint" 'checkpoint succeeded: checkpoint [0-9]+'
expect_changes "one request for one checkpoint" 1

first=$(screen | grep -Eo 'succeeded: checkpoint [0-9]+')
touch "$lose"
open_question
press y e s Enter
expect "a lost answer is not called a failure" 'checkpoint unknown whether it ran'
press q
expect "quitting asks once more" 'q again to quit'
press j
rm -f "${lose:?}"
tries=0
# The state is asked for by the id chosen before sending.
until screen | grep -E 'succeeded: checkpoint [0-9]+' | grep -qv "$first"; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || fail "the outcome of a lost answer"
    sleep 0.5
done
echo "ok   the outcome of a lost answer"
expect_changes "a lost answer does not repeat the request" 2

touch "$lose"
open_question
press y e s Enter
expect "another lost answer" 'checkpoint unknown whether it ran'
press Escape Escape
expect "leaving the list asks once more too" 'q again to quit'
press Escape
expect "quit" 'HAS QUIT'
expect "what was sent stays on the terminal" 'trigger id [0-9a-f]{32}'
expect "and that it may still run" 'It may still run'
expect_changes "quitting sends nothing" 3

start_flinktop --allow-actions
open_question
press y e s Enter
expect "one more lost answer" 'checkpoint unknown whether it ran'
press x C-c
expect "Ctrl-C quits at once, also from the dialog" 'HAS QUIT'
expect "and leaves the same trace" 'It may still run'

rm -f "${lose:?}"
start_flinktop --allow-actions
press x
expect "the menu has a savepoint too" 'Take a savepoint'
press j Enter
expect "the question says where it goes" 'written to file:///savepoints'
expect "and that the disk may not be shared" 'disk of one machine'
sleep 0.7
press y e s Enter
case $image in
    # They cannot write the state of this job in the canonical format.
    *:2.0* | *:2.1*) expect "a failed savepoint is a failure" 'savepoint failed, job is [A-Z]+' ;;
    *)
        expect "savepoint" 'savepoint succeeded: file:/savepoints/savepoint-'
        docker exec "$name-jobmanager" sh -c 'ls /savepoints/savepoint-*/_metadata' >/dev/null ||
            fail "the savepoint is not where flinktop says"
        echo "ok   the savepoint is there"
        ;;
esac
expect_changes "one request for one savepoint" 5

# A failed savepoint restarts the job on some versions, and only a running one can be stopped.
sleep 3
expect "the job runs" 'RUNNING +duration'
press x j j Enter
expect "no rescale without the Adaptive Scheduler" 'needs the Adaptive Scheduler'
press Escape x j j j Enter
expect "the question says that the job ends" 'then stops'
expect "and asks for the job id" "Type $(echo "$job" | cut -c1-6) and enter"
sleep 0.7
press y e s Enter
expect "yes does not stop a job" 'That does not match'
expect_changes "nor is anything sent" 5
# shellcheck disable=SC2046
press $(echo "$job" | cut -c1-6 | sed 's/./& /g') Enter
state() {
    python3 -c 'import json, sys, urllib.request as u
print(json.load(u.urlopen(f"http://{sys.argv[1]}:8081/jobs/{sys.argv[2]}"))["state"])' "$address" "$job"
}
case $image in
    *:2.0* | *:2.1*) expect "a failed stop is a failure" 'stop with savepoint failed, job is [A-Z]+' ;;
    *)
        expect "stop" 'stop with savepoint succeeded: file:/savepoints/savepoint-'
        [ "$(state)" = FINISHED ] || fail "the job is $(state), not FINISHED"
        echo "ok   the job has finished"
        ;;
esac
expect_changes "one request for one stop" 6

# Where the stop failed, the same job still runs.
if [ "$(state)" = FINISHED ]; then job=$(submit); fi
checkpoints() {
    docker exec "$name-jobmanager" sh -c "ls /savepoints/checkpoints/$job | grep -c chk-" || true
}
tries=0
until [ "$(state)" = RUNNING ] && [ "$(checkpoints)" != 0 ]; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || fail "the job took no checkpoint"
    sleep 0.5
done
start_flinktop --allow-actions
press x j j j j Enter
expect "the question says that checkpoints go" 'Its checkpoints will be DELETED. The latest, [0-9]+'
expect "and asks for the job id" "Type $(echo "$job" | cut -c1-6) and enter"
sleep 0.7
press y e s Enter
expect "yes does not cancel a job" 'That does not match'
expect_changes "nor is anything sent" 6
# shellcheck disable=SC2046
press $(echo "$job" | cut -c1-6 | sed 's/./& /g') Enter
expect "cancel" 'cancel succeeded: the job is CANCELED'
[ "$(state)" = CANCELED ] || fail "the job is $(state), not CANCELED"
[ "$(checkpoints)" = 0 ] || fail "the checkpoints are still there"
echo "ok   the job is canceled and its checkpoints are gone, as the question said"
expect_changes "one request for one cancel" 7

tmux kill-session -t "$session"
kill "$recorder"
docker rm -f "$name-jobmanager" "$name-taskmanager" >/dev/null
rm -f "${work:?}/port"
start_cluster 'jobmanager.scheduler: adaptive'
tries=0
# Its first checkpoint changes what the question says, and flinktop then asks again.
until python3 -c 'import json, sys, urllib.request as u
job = f"http://{sys.argv[1]}:8081/jobs/{sys.argv[2]}"
read = lambda path: json.load(u.urlopen(job + path))
sys.exit(read("")["state"] != "RUNNING" or not read("/checkpoints")["latest"]["completed"])' \
    "$address" "$job"; do
    tries=$((tries + 1))
    [ "$tries" -lt 60 ] || fail "the job took no checkpoint"
    sleep 0.5
done
start_flinktop --allow-actions
press x j j Enter
expect "the vertices and their parallelism" 'now 1, at most 1 +new: _'
press 2 Enter
expect "the question says that the job starts again" 'now 1, new 2'
sleep 0.7
press y e s Enter
expect "yes does not rescale a job" 'That does not match'
expect_changes "nor is anything sent" 7
# shellcheck disable=SC2046
press $(echo "$job" | cut -c1-6 | sed 's/./& /g') Enter
expect "rescale" 'rescale \(#1 .*, now 1, new 2\) succeeded'
now=$(python3 -c 'import json, sys, urllib.request as u
job = json.load(u.urlopen(f"http://{sys.argv[1]}:8081/jobs/{sys.argv[2]}"))
print(job["state"], *[vertex["parallelism"] for vertex in job["vertices"]])' "$address" "$job")
[ "$now" = "RUNNING 2 1" ] || fail "the job is $now"
echo "ok   only the chosen vertex has another parallelism"
expect_changes "one request for one rescale" 8

# Flink reports only that the checkpoint failed. Why is in the log of the JobManager.
docker exec --user 0 "$name-jobmanager" sh -c \
    'chown -R root /savepoints/checkpoints && chmod -R 555 /savepoints/checkpoints'
start_flinktop --lang en
press Escape Tab Tab
expect "analysis finds the problem" '● +State machine job'
press a
expect "and its cause" 'Flink could not use a file or directory it needs'
expect "with the line of the log" 'Mkdirs failed to create'
expect_changes "without changing anything" 8
