#!/usr/bin/env bash
# Run from the extracted archive. State and credentials stay outside public/.
set -euo pipefail
umask 077
state=.flower-demo
export DEMO_SERVER="127.0.0.1:${FLOWER_DEMO_SERVER_PORT:-18080}"

case "$1" in
  serve)
    mkdir -p "$state/server" "$state/sessions"
    openssl rand -hex 32 > "$state/server/.demo-token"
    export FLOWER_ADMIN_TOKEN
    FLOWER_ADMIN_TOKEN=$(cat "$state/server/.demo-token")
    exec cargo-flower serve --dir "$state/server" --id 1 --bootstrap 1 \
      --http "$DEMO_SERVER" --raft 127.0.0.1:0 --admin-ui false
    ;;
  web)
    # Keep Caddy's autosave and instance metadata local to the demo.
    export XDG_CONFIG_HOME="$PWD/$state/config" XDG_DATA_HOME="$PWD/$state/data"
    export DEMO_BIND=127.0.0.1 DEMO_PUBLIC=public DEMO_DISPATCH_TOKEN
    DEMO_DISPATCH_TOKEN=$(cat "$state/sessions/dispatcher")
    exec caddy run --config Caddyfile --adapter caddyfile
    ;;
  *) exit 2 ;;
esac
