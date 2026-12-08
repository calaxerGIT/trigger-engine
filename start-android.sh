#!/data/data/com.termux/files/usr/bin/bash
# Trigger Engine launcher for Android (Termux).
#
# One-time setup in Termux:
#   pkg update && pkg install python termux-api
#   (also install the "Termux:API" app from F-Droid so the browser can auto-open)
#
# Run:   bash start-android.sh                  # empty engine
#        bash start-android.sh my-config.toml   # with a config
#        bash start-android.sh --remote         # also reachable from other devices (token login)
cd "$(dirname "$0")" || exit 1
termux-wake-lock 2>/dev/null && echo "[android] wake lock on: polling keeps running with the screen off"
trap 'termux-wake-unlock 2>/dev/null' EXIT
python gui.py "$@"
