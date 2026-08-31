#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 ]]; then
  echo "Usage: ./overlay_voiceover.sh /path/to/voiceover.m4a [output.mp4]"
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
VIDEO="$SCRIPT_DIR/output/ray_kmeans_dashboard_demo_silent.mp4"
AUDIO="$1"
OUTPUT="${2:-$SCRIPT_DIR/output/ray_kmeans_dashboard_demo_narrated.mp4}"

ffmpeg -y \
  -i "$VIDEO" \
  -i "$AUDIO" \
  -filter:a "loudnorm=I=-16:TP=-1.5:LRA=11,afade=t=in:st=0:d=0.4,afade=t=out:st=87:d=0.8" \
  -map 0:v:0 -map 1:a:0 \
  -c:v copy -c:a aac -b:a 192k -ar 48000 \
  -shortest -movflags +faststart \
  "$OUTPUT"

echo "Created: $OUTPUT"
