#!/bin/sh
set -eu

data_dir="${KAFKA_DATA_DIR:-/var/lib/kafka}"
app_dir="${KAFKA_APP_DIR:-/app}"
broker_port="${KAFKA_PORT:-9092}"
controller_port="${KAFKA_CONTROLLER_PORT:-9093}"
advertised_host="${KAFKA_ADVERTISED_HOST:-localhost}"

for port in "$broker_port" "$controller_port"; do
  case "$port" in
    ''|*[!0-9]*) echo 'Kafka ports must be numbers' >&2; exit 1 ;;
  esac
done

umask 077
mkdir -p "$data_dir"

certificate_valid() {
  [ -s "$1" ] && openssl x509 -in "$1" -noout -checkend 86400 >/dev/null 2>&1
}

certificate_matches_key() {
  [ -s "$1" ] && [ -s "$2" ] || return 1
  certificate_public_key="$(openssl x509 -in "$1" -pubkey -noout 2>/dev/null)" || return 1
  private_public_key="$(openssl pkey -in "$2" -pubout 2>/dev/null)" || return 1
  [ "$certificate_public_key" = "$private_public_key" ]
}

local_certificate_valid() {
  certificate_valid "$1" && certificate_matches_key "$1" "$2" && \
    openssl verify -CAfile "$tls_dir/ca.crt" "$1" >/dev/null 2>&1
}

if [ ! -f "$data_dir/meta.properties" ]; then
  cluster_id="$(node "$app_dir/dist/bin/kafka-storage.js" random-uuid)"
  node "$app_dir/dist/bin/kafka-storage.js" format \
    --cluster-id="$cluster_id" \
    --log-dir "$data_dir" \
    --controller-host 127.0.0.1 \
    --controller-port "$controller_port"
fi

if ! certificate_valid "$data_dir/controller.crt" || \
  ! certificate_matches_key "$data_dir/controller.crt" "$data_dir/controller.key"; then
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 3650 \
    -keyout "$data_dir/controller.key" \
    -out "$data_dir/controller.crt" \
    -subj '/CN=localhost' \
    -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,digitalSignature,keyEncipherment,keyCertSign' \
    -addext 'extendedKeyUsage=serverAuth,clientAuth'
fi

tls_dir="$data_dir/tls"
mkdir -p "$tls_dir"
host_alt_name="$(node -e '
  const { isIP } = require("node:net");
  const host = process.argv[1];
  if (isIP(host)) process.stdout.write(`IP:${host}`);
  else if (/^[a-zA-Z0-9](?:[a-zA-Z0-9.-]*[a-zA-Z0-9])?$/.test(host)) process.stdout.write(`DNS:${host}`);
  else throw new Error("KAFKA_ADVERTISED_HOST must be a DNS name or IP address");
' "$advertised_host")"

new_ca=false
if ! certificate_valid "$tls_dir/ca.crt" || ! certificate_matches_key "$tls_dir/ca.crt" "$tls_dir/ca.key"; then
  openssl req -x509 -newkey rsa:2048 -nodes -sha256 -days 3650 \
    -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.crt" \
    -subj '/CN=Kafka local CA' \
    -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign'
  new_ca=true
fi

if [ "$new_ca" = true ] || ! local_certificate_valid "$tls_dir/broker.crt" "$tls_dir/broker.key" || \
  [ ! -f "$tls_dir/broker-host" ] || [ "$(cat "$tls_dir/broker-host")" != "$advertised_host" ]; then
  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -keyout "$tls_dir/broker.key" -out "$tls_dir/broker.csr" \
    -subj '/CN=kafka-broker' \
    -addext 'basicConstraints=critical,CA:FALSE' \
    -addext 'keyUsage=critical,digitalSignature,keyEncipherment' \
    -addext 'extendedKeyUsage=serverAuth,clientAuth' \
    -addext "subjectAltName=DNS:localhost,IP:127.0.0.1,$host_alt_name"
  openssl x509 -req -sha256 -days 365 -copy_extensions copy \
    -in "$tls_dir/broker.csr" -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" \
    -CAcreateserial -out "$tls_dir/broker.crt"
  printf '%s\n' "$advertised_host" > "$tls_dir/broker-host"
fi

if [ "$new_ca" = true ] || ! local_certificate_valid "$tls_dir/client.crt" "$tls_dir/client.key"; then
  openssl req -new -newkey rsa:2048 -nodes -sha256 \
    -keyout "$tls_dir/client.key" -out "$tls_dir/client.csr" \
    -subj '/CN=quickstart' \
    -addext 'basicConstraints=critical,CA:FALSE' \
    -addext 'keyUsage=critical,digitalSignature' \
    -addext 'extendedKeyUsage=clientAuth'
  openssl x509 -req -sha256 -days 365 -copy_extensions copy \
    -in "$tls_dir/client.csr" -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" \
    -CAcreateserial -out "$tls_dir/client.crt"
fi

cat > "$data_dir/local-stack.properties" <<EOF
process.roles=broker,controller
node.id=1
listeners=BROKER://0.0.0.0:$broker_port,CONTROLLER://0.0.0.0:$controller_port
advertised.listeners=BROKER://localhost:$broker_port
listener.security.protocol.map=BROKER:SSL,CONTROLLER:SSL
inter.broker.listener.name=BROKER
controller.listener.names=CONTROLLER
controlled.shutdown.enable=false
listener.name.broker.ssl.client.auth=required
listener.name.controller.ssl.client.auth=required
EOF

exec node "$app_dir/dist/bin/kafka-server.js" \
  --config "$data_dir/local-stack.properties" \
  --log-dir "$data_dir" \
  --advertised-host "$advertised_host" \
  --controller-bind-host 0.0.0.0 \
  --tls-cert-file "$tls_dir/broker.crt" \
  --tls-key-file "$tls_dir/broker.key" \
  --tls-ca-file "$tls_dir/ca.crt" \
  --controller-tls-cert-file "$data_dir/controller.crt" \
  --controller-tls-key-file "$data_dir/controller.key" \
  --controller-tls-ca-file "$data_dir/controller.crt"
