#!/usr/bin/env bash
# The right half of the README GIF: screenshot the Grafana dashboard every few seconds while
# demo.tape records the terminal, so both halves show the same real run. Stops when the
# stop-file appears (touched by the recording driver when vhs exits).
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p frames && rm -f frames/*.png

URL='http://grafana:3000/d/llm-meter-overview/llm-meter-overview?kiosk&from=now-5m&to=now&refresh=5s'
i=0
while [ ! -f stop ]; do
  i=$((i + 1))
  docker run --rm --network llm-meter_default -v "$PWD/frames:/out" \
    --entrypoint chromium-browser zenika/alpine-chrome \
    --headless --no-sandbox --disable-gpu --hide-scrollbars \
    --screenshot="/out/$(printf 'f%04d' "$i").png" \
    --window-size=1600,900 --virtual-time-budget=12000 "$URL" >/dev/null 2>&1 || true
done
echo "captured $i frames"
