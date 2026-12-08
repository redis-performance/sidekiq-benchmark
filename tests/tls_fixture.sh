#!/usr/bin/env bash
# Start two disposable, single-group endpoints for the TLS queue integration test.
set -euo pipefail
binary=$(realpath "$1")
tmp=$(mktemp -d)
containers=()
cleanup() {
    for container in "${containers[@]}"; do docker rm -f "$container" >/dev/null; done
    rm -rf "$tmp"
}
trap cleanup EXIT
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=queue-test-CA \
    -keyout "$tmp/ca.key" -out "$tmp/ca.pem" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -subj /CN=localhost \
    -keyout "$tmp/server.key" -out "$tmp/server.csr" >/dev/null 2>&1
printf '%s\n' 'subjectAltName=IP:127.0.0.1,DNS:localhost' 'extendedKeyUsage=serverAuth' \
    'basicConstraints=CA:FALSE' >"$tmp/ext.cnf"
openssl x509 -req -in "$tmp/server.csr" -CA "$tmp/ca.pem" -CAkey "$tmp/ca.key" \
    -CAcreateserial -days 1 -extfile "$tmp/ext.cnf" -out "$tmp/server.pem" >/dev/null 2>&1
# Only mount the server's own credentials into the containers.
mkdir "$tmp/server"
cp "$tmp"/{ca.pem,server.key,server.pem} "$tmp/server/"
urls=()
for group in X25519 X25519MLKEM768; do
    cat >"$tmp/server/$group.cnf" <<EOF
openssl_conf=init
[init]
ssl_conf=ssl
[ssl]
system_default=policy
[policy]
Groups=$group
EOF
    id=$(docker run -d --user "$(id -u):$(id -g)" -v "$tmp/server:/tls:ro" \
        -e "OPENSSL_CONF=/tls/$group.cnf" -p 127.0.0.1::6380 redis:8.8.0 \
        redis-server --port 0 --tls-port 6380 --tls-ca-cert-file /tls/ca.pem \
        --tls-cert-file /tls/server.pem --tls-key-file /tls/server.key --tls-auth-clients no \
        --tls-protocols TLSv1.3 --tls-ciphersuites TLS_AES_128_GCM_SHA256 --save '' --appendonly no)
    containers+=("$id")
    for ((i=0;i<60;i++)); do
        if docker exec "$id" redis-cli --tls --cacert /tls/ca.pem -p 6380 ping 2>/dev/null | grep -q PONG; then break; fi
        if ((i==59)); then docker logs "$id"; exit 1; fi
        sleep 0.25
    done
    urls+=("rediss://$(docker port "$id" 6380/tcp)/12")
done
python3 "$(dirname "$0")/tls_groups.py" "$binary" "$tmp/ca.pem" "${urls[@]}"
for i in 0 1; do
    groups=(X25519 X25519MLKEM768)
    QUEUE_TLS_URL="${urls[$i]}" QUEUE_TLS_GROUP="${groups[$i]}" QUEUE_TLS_CA="$tmp/ca.pem" \
        cargo test --locked --features pq-tls --test tls_reconnect -- --ignored
done
