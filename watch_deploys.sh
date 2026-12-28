#!/bin/bash
D=$(cd "$(dirname "$0")" && pwd)
while true; do
  python3 "$D/deploy_poll.py" >> "$SENTINEL_STATE_DIR/events.log" 2>> "$SENTINEL_STATE_DIR/deploy_poll.err"
  sleep 60
done
