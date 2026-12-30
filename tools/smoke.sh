#!/bin/sh
# Opens every screen of flinktop against a running Flink cluster and checks that it shows
# data. Needs tmux, and a cluster that runs examples/streaming/StateMachineExample.jar with a
# parallelism of 2, as tools/start-flink.sh sets one up.
#
# usage: tools/smoke.sh <flinktop binary> <REST url> [more flinktop options]
set -eu

binary=$1
url=$2
shift 2
session="flinktop-smoke-$$"

screen() { tmux capture-pane -p -t "$session"; }

press() {
    for key in "$@"; do
        tmux send-keys -t "$session" "$key"
        sleep 0.2
    done
}

# Flink collects metrics only once asked, so a screen can take some refreshes to fill.
expect() {
    what=$1
    pattern=$2
    tries=0
    until screen | grep -Eq "$pattern"; do
        tries=$((tries + 1))
        if [ "$tries" -ge 60 ]; then
            echo "FAIL $what: no match for: $pattern"
            screen
            exit 1
        fi
        sleep 0.5
    done
    if screen | grep -q 'Could not load\|panicked'; then
        echo "FAIL $what: it shows an error"
        screen
        exit 1
    fi
    echo "ok   $what"
}

trap 'tmux kill-session -t "$session" 2>/dev/null || true' EXIT
# tmux joins the arguments into one shell command.
tmux -u new-session -d -s "$session" -x 120 -y 40 "$binary --url $url --interval 1 $*; echo HAS QUIT \$?; sleep 60"

expect "jobs" 'ok +RUNNING +State machine job'
press Enter
expect "job opens on its graph" '┏ #1 Source'
press 1
expect "vertices" 'Source: .* +2 +|Source: .* +1 +[0-9]+%'
for tab in SubTasks Attempts TaskManagers BackPressure Watermarks Accumulators Timeline; do
    press ']'
    case $tab in
        SubTasks) expect "vertex $tab" 'ATT' ;;
        Attempts) expect "vertex $tab" 'No earlier attempts' ;;
        TaskManagers) expect "vertex $tab" 'TASKMANAGER' ;;
        BackPressure) expect "vertex $tab" 'LEVEL|no back pressure sample' ;;
        Watermarks) expect "vertex $tab" 'WATERMARK|No watermarks' ;;
        Accumulators) expect "vertex $tab" 'No user accumulators' ;;
        Timeline) expect "vertex $tab" 'STARTUP' ;;
    esac
done
press ']'
expect "vertex Metrics" 'numRecordsOutPerSecond +[0-9]'
press m m
expect "all metrics" 'lines 1-[0-9]+ of [0-9]+'
press / b u s y
expect "a metric filter while it is typed" 'accumulateBusyTimeMs +[0-9]'
press Enter Escape
expect "the usual metrics after Esc" 'numRecordsOutPerSecond +[0-9]'
press ']'
expect "vertex FlameGraph" 'Flame graphs are off'
press 2
expect "checkpoints" 'COMPLETED +CHECKPOINT'
press j j Enter
expect "checkpoint details" '# +DURATION +DELAY'
press Escape
expect "back to the checkpoints" 'TRIGGERED'
press ']'
expect "checkpoint configuration" 'execution.checkpointing.interval +2.0s'
press 3
expect "exceptions" 'No exceptions recorded'
press 4
expect "diagnosis" 'No bottleneck, checkpoint problem or recent failure'
press 5
expect "job configuration" 'Restart strategy'
press ']'
expect "job accumulators" 'no user accumulators'
press ']'
expect "job graph" '┏ #1 Source'
press l Enter
expect "vertex opened from the graph" '#2 Detail'
press g
expect "job graph on that vertex" '┏ #2 '
press m
expect "job graph as a list" '● +#1 Source'
press ']'
expect "data skew" '[0-9]+% +[0-9.]+[kM]?/[0-9.]+[kM]?'
press Escape Tab
expect "cluster" '[0-9.]+ MB / [0-9.]+ [MG]B +[0-9]+%'
press Enter
expect "log" '404|500|docker logs|rows'
press 3
expect "log list" 'Log files|No log files'
press 4
expect "thread dump" 'thread dump rows'
press 5
expect "config" 'jobmanager.rpc.address'
press 6
expect "environment" 'JVM options'
press 7
expect "JobManager metrics" 'Heap +[0-9.]+ MB'
press Escape
expect "cluster again" 'JobManager and TaskManagers'
press j Enter 5
expect "TaskManager metrics" 'Segments +[0-9]'
press Escape Tab
# It takes half a minute to tell that every node responds.
expect "analysis" 'No problem found\.'
press BTab BTab
expect "back to the jobs" 'Jobs \([0-9]+\)'
press q
expect "quit" '^HAS QUIT 0'

# macOS has no setsid.
command -v setsid >/dev/null || exit 0
# In a session of its own it has no terminal, as when cron starts it.
if setsid -w "$binary" --url "$url" "$@" </dev/null >/dev/null 2>&1; then code=0; else code=$?; fi
if [ "$code" -ne 1 ]; then
    echo "FAIL without a terminal: exit code $code"
    exit 1
fi
echo "ok   without a terminal"
