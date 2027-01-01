#!/usr/bin/env bash
# Official cooldown: AC power, lid open, 1-min load < 2.5, 5-min load < 4,
# duetexpertd under 20% CPU. Same check before every measured run.
set -euo pipefail
for i in $(seq 1 80); do
  if ! pmset -g batt 2>/dev/null | grep -q "AC Power"; then
    echo "$(date +%H:%M:%S) not on AC"
    sleep 15
    continue
  fi
  if ioreg -r -k AppleClamshellState -d 4 2>/dev/null | grep -q '"AppleClamshellState" = Yes'; then
    echo "$(date +%H:%M:%S) lid closed"
    sleep 15
    continue
  fi
  read -r _ one five _ <<<"$(sysctl -n vm.loadavg | tr -d '{}')"
  cpu=$(ps -p 780 -o pcpu= | tr -d ' ')
  echo "$(date +%H:%M:%S) settle 1min=$one 5min=$five duet=${cpu:-gone}"
  awk -v a="$one" -v b="$five" -v c="${cpu:-0}" 'BEGIN { exit !(a < 2.5 && b < 4 && c < 20) }' && exit 0
  sleep 15
done
echo "load did not settle" >&2
exit 1
