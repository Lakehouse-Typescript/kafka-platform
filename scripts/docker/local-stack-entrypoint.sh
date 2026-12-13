#!/bin/sh
set -eu

data_dir="${KAFKA_DATA_DIR:-/var/lib/kafka}"
mkdir -p "$data_dir"

if [ ! -f "$data_dir/meta.properties" ]; then
  cluster_id="$(node /app/dist/bin/kafka-storage.js random-uuid)"
  node /app/dist/bin/kafka-storage.js format \
    --cluster-id "$cluster_id" \
    --log-dir "$data_dir" \
    --controller-host 127.0.0.1 \
    --controller-port 9093
fi

if [ ! -s "$data_dir/controller.crt" ] || [ ! -s "$data_dir/controller.key" ]; then
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 3650 \
    -keyout "$data_dir/controller.key" \
    -out "$data_dir/controller.crt" \
    -subj '/CN=localhost' \
    -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign' \
    -addext 'extendedKeyUsage=serverAuth,clientAuth'
fi

exec node /app/dist/bin/kafka-server.js \
  --log-dir "$data_dir" \
  --host 0.0.0.0 \
  --advertised-host "${KAFKA_ADVERTISED_HOST:-localhost}" \
  --controller-bind-host 0.0.0.0 \
  --controller-tls-cert-file "$data_dir/controller.crt" \
  --controller-tls-key-file "$data_dir/controller.key" \
  --controller-tls-ca-file "$data_dir/controller.crt"
