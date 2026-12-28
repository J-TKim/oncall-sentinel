#!/bin/bash
LOG="$1"
SEEN="$2"
while [ "$(wc -l < "$LOG")" -le "$SEEN" ]; do
  sleep 5
done
tail -n +"$((SEEN + 1))" "$LOG"
