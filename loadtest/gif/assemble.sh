#!/usr/bin/env bash
# Assemble the README GIF from one real run: terminal.mp4 (vhs, recorded by demo.tape) on the
# left, the Grafana dashboard frames of the SAME run (capture-grafana.sh) on the right.
# Real time ~2 minutes, compressed to ~20s. The compression is the only edit: no frame is
# reordered, dropped scenes are just speed, and both halves come from one wall clock.
set -euo pipefail
cd "$(dirname "$0")"

FRAMES_DIR=${1:-frames}
TERM_SECONDS=$(ffprobe -v error -show_entries format=duration -of csv=p=0 terminal.mp4)
N_FRAMES=$(ls "$FRAMES_DIR"/*.png | wc -l | tr -d ' ')
# Make the Grafana slideshow the same duration as the terminal recording, so side-by-side
# time lines up: framerate = frames / seconds.
RATE=$(python3 -c "print($N_FRAMES / $TERM_SECONDS)")

ffmpeg -y -framerate "$RATE" -pattern_type glob -i "$FRAMES_DIR/*.png" \
  -c:v libx264 -pix_fmt yuv420p grafana.mp4

# Same height, side by side, then ~6x time compression down to ~20s, 12fps GIF via palette.
SPEED=$(python3 -c "print(20.0 / $TERM_SECONDS)")
ffmpeg -y -i terminal.mp4 -i grafana.mp4 -filter_complex "
  [0:v]scale=-2:800[t];
  [1:v]scale=-2:800[g];
  [t][g]hstack=inputs=2,setpts=PTS*${SPEED},fps=12,scale=1600:-2:flags=lanczos,split[a][b];
  [a]palettegen=max_colors=128[p];
  [b][p]paletteuse=dither=bayer
" ../../docs/images/demo.gif

ls -la ../../docs/images/demo.gif
