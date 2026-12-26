#!/bin/sh
# Starts a local Flink cluster with one streaming job, for trying flinktop and for CI.
#
# usage: tools/start-flink.sh <image> [true for HTTPS]
#
# The REST API listens on port 8081, or on $PORT. With HTTPS, flink-tls/ca.pem holds the
# certificate to trust. To remove the cluster:
#   docker rm -f flinktop-jobmanager flinktop-taskmanager
set -eu

image=$1
tls=${2:-false}
port=${PORT:-8081}
password=changeit

properties="jobmanager.rpc.address: flinktop-jobmanager
taskmanager.numberOfTaskSlots: 2"
keys=$(pwd)/flink-tls
mkdir -p "$keys"
if [ "$tls" = true ]; then
    # Flink's image runs as another user than the one who calls this.
    chmod 777 "$keys"
    # keytool refuses to overwrite an entry of an earlier run.
    rm -f "${keys:?}/key.p12" "${keys:?}/trust.p12"
    docker run --rm -v "$keys:/keys" --entrypoint sh "$image" -ec "
        cd /keys
        keytool -genkeypair -alias rest -keyalg RSA -validity 30 -dname CN=flinktop-test \
            -ext san=dns:localhost,dns:flinktop-jobmanager \
            -keystore key.p12 -storetype PKCS12 -storepass $password
        keytool -exportcert -rfc -alias rest -keystore key.p12 -storepass $password > ca.pem
        keytool -importcert -noprompt -alias rest -file ca.pem \
            -keystore trust.p12 -storetype PKCS12 -storepass $password
        chmod 644 key.p12 trust.p12 ca.pem"
    chmod 755 "$keys"
    properties="$properties
security.ssl.rest.enabled: true
security.ssl.rest.keystore: /keys/key.p12
security.ssl.rest.keystore-password: $password
security.ssl.rest.key-password: $password
security.ssl.rest.truststore: /keys/trust.p12
security.ssl.rest.truststore-password: $password"
fi

docker network inspect flinktop >/dev/null 2>&1 || docker network create flinktop >/dev/null
docker run -d --name flinktop-jobmanager --network flinktop -p "127.0.0.1:$port:8081" \
    -v "$keys:/keys:ro" -e FLINK_PROPERTIES="$properties" "$image" jobmanager >/dev/null
docker run -d --name flinktop-taskmanager --network flinktop \
    -v "$keys:/keys:ro" -e FLINK_PROPERTIES="$properties" "$image" taskmanager >/dev/null

tries=0
until docker logs flinktop-jobmanager 2>&1 | grep -q 'Registering TaskManager'; do
    tries=$((tries + 1))
    if [ "$tries" -ge 60 ]; then
        docker logs flinktop-jobmanager
        echo "the TaskManager did not register" >&2
        exit 1
    fi
    sleep 1
done
# Two subtasks, since one alone cannot be skewed.
docker exec flinktop-jobmanager ./bin/flink run -d -p 2 examples/streaming/StateMachineExample.jar
