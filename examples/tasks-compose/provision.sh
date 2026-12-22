#!/usr/bin/env bash
# Docker and Process Compose use the same guest deployment and seed calls.
set -euo pipefail
umask 077
if [[ ${1:-} == --native ]]; then
  cli=cargo-flower
  host=127.0.0.1
  port=${FLOWER_DEMO_SERVER_PORT:-18080}
  server=.flower-demo/server
  sessions=.flower-demo/sessions
  demo=.
  random_token() { openssl rand -hex 32; }
  digest_token() { openssl dgst -sha256 -r; }
else
  cli=flower
  host=flower
  port=8080
  server=/server
  sessions=/data
  demo=/demo
  random_token() { cat /proc/sys/kernel/random/uuid; }
  digest_token() { sha256sum; }
fi
export FLOWER_ADMIN_TOKEN
FLOWER_ADMIN_TOKEN=$(cat "$server/.demo-token")
export FLOWER_ENDPOINT="http://$host:$port"
for module in tasks routes; do
  "$cli" deploy --db demo --module "$module" --wasm "$demo/$module.wasm"
done

# The image contains Bash and coreutils. Send each bootstrap call to the
# private node and fail the init service if Flower rejects it.
post() {
  local body=$1 status
  exec 3<>"/dev/tcp/$host/$port"
  printf 'POST /v1/mutate HTTP/1.1\r\nHost: %s\r\nContent-Type: application/json\r\nAuthorization: Bearer %s\r\nContent-Length: %s\r\nConnection: close\r\n\r\n%s' \
    "$host" "$FLOWER_ADMIN_TOKEN" "${#body}" "$body" >&3
  read -rt 15 status <&3
  exec 3>&-
  if [[ "$status" != "HTTP/1.1 200 "* ]]; then
    printf 'Routes bootstrap failed (%s)\n' "$status" >&2
    return 1
  fi
}

# Keep role credentials stable across restarts. None has operator privileges.
if [[ ! -s "$sessions/dispatcher" ]]; then
  random_token > "$sessions/dispatcher.tmp"
  mv "$sessions/dispatcher.tmp" "$sessions/dispatcher"
fi
for role in Alice Karim dispatcher; do
  token="demo-driver:$role"
  if [[ "$role" == dispatcher ]]; then token=$(cat "$sessions/dispatcher"); fi
  digest=$(printf %s "$token" | digest_token)
  post "{\"db\":\"demo\",\"module\":\"routes\",\"name\":\"grant\",\"principal\":{\"subject\":\"dispatcher\"},\"args\":{\"digest\":\"${digest%% *}\",\"driver\":\"$role\"}}"
done
if [[ ! -e "$sessions/.seeded" ]]; then
  post '{"db":"demo","module":"routes","name":"assign","principal":{"subject":"dispatcher"},"args":{"parcel":"COLIS-001","driver":"Alice"},"idempotency_key":"demo-routes-seed-1"}'
  touch "$sessions/.seeded"
fi
