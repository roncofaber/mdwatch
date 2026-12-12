#!/usr/bin/env bash
# mdwatch hook: append every event as one line to hooks.log in the mdwatch home
event=$(tr -d '\n' | tr -s ' ') || exit 0
echo "$(date -u +%FT%T) $event" >> "${MDWATCH_HOME:-$HOME/.mdwatch}/hooks.log"
