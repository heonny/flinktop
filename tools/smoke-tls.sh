#!/bin/sh
# Checks that flinktop refuses what it should over HTTPS. Needs tmux, openssl, and a cluster
# started with `tools/start-flink.sh <image> true`.
#
# usage: tools/smoke-tls.sh <flinktop binary> <https REST url> <the cluster's ca.pem>
set -eu

binary=$1
url=$2
ca=$3
session="flinktop-tls-$$"
work=$(mktemp -d)

cleanup() {
    tmux kill-session -t "$session" 2>/dev/null || true
    rm -f "${work:?}/other.key"
    rmdir "$work"
}
trap cleanup EXIT

# usage: expect <what> <pattern> <flinktop options>
expect() {
    what=$1
    pattern=$2
    shift 2
    tmux -u new-session -d -s "$session" -x 200 -y 12 "$binary $* 2>&1; sleep 30"
    tries=0
    until tmux capture-pane -p -t "$session" | grep -Eq "$pattern"; do
        tries=$((tries + 1))
        if [ "$tries" -ge 40 ]; then
            echo "FAIL $what: no match for: $pattern"
            tmux capture-pane -p -t "$session"
            exit 1
        fi
        sleep 0.25
    done
    tmux kill-session -t "$session"
    echo "ok   $what"
}

openssl genrsa -out "$work/other.key" 2048 2>/dev/null

expect "refuses an unknown authority" 'not signed by a trusted authority' --url "$url"
expect "accepts the given authority" 'State machine job' --url "$url" --ca-cert "$ca"
expect "says when it does not check" 'certificate not checked.*Flink [0-9]' --url "$url" --insecure
expect "refuses a key of another certificate" 'does not belong to the certificate' \
    --url "$url" --ca-cert "$ca" --client-cert "$ca" --client-key "$work/other.key"
