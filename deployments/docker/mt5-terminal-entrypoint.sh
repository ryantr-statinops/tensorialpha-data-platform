#!/bin/sh
# TensoriAlpha Platform wrapper entrypoint for the mt5-terminal (Wine) container.
#
# The upstream mt5linux image already provides Wine, the MetaTrader 5
# terminal, the mt5server.exe RPC bridge (port 18812) and a VNC/noVNC UI.
# This wrapper only applies TensoriAlpha defaults and validates local-only
# credentials before delegating to the upstream entrypoint. Credentials are
# read from the host .env file by Docker Compose and are never baked into
# the image.
set -eu

export MT5_HOST="${MT5_HOST:-0.0.0.0}"
export RPYC_PORT="${RPYC_PORT:-18812}"
export NOVNC_HOST="${NOVNC_HOST:-0.0.0.0}"

if [ -z "${MT5_LOGIN:-}" ] || [ -z "${MT5_PASSWORD:-}" ] || [ -z "${MT5_SERVER:-}" ]; then
  echo "mt5-terminal: MT5_LOGIN/MT5_PASSWORD/MT5_SERVER not fully set;" \
       "the terminal will start without autologin - log in via noVNC." >&2
fi

if [ -z "${VNC_PASSWORD:-}" ]; then
  echo "mt5-terminal: VNC_PASSWORD is unset; set it in .env before exposing noVNC." >&2
fi

# Delegate to the upstream mt5linux entrypoint (path varies by image tag).
for candidate in /app/src/main.sh /entrypoint.sh /usr/local/bin/entrypoint.sh; do
  if [ -x "$candidate" ]; then
    echo "mt5-terminal: starting upstream entrypoint $candidate (RPC port $RPYC_PORT)" >&2
    exec "$candidate" "$@"
  fi
done

echo "mt5-terminal: upstream entrypoint not found in image" >&2
exit 1
