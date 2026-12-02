#!/usr/bin/env bash
# Cut the test video into the fixed-length segments synthetic cameras replay.
#
# Cutting uses stream copy (no re-encode), so it only works because the test
# video has a keyframe every 2 s: every 4 s boundary lands on a keyframe.
# Each segment starts with a keyframe and plays on its own.
#
# Usage: scripts/cut-segments.sh [input] [output-dir]
#        (default: testdata/sample.ts testdata/segments)
# Env:   SEGMENT_SECONDS=4  FORCE=1
set -euo pipefail

IN="${1:-testdata/sample.ts}"
OUT_DIR="${2:-testdata/segments}"
SEGMENT_SECONDS="${SEGMENT_SECONDS:-4}"

command -v ffmpeg >/dev/null || { echo "error: ffmpeg not found (brew install ffmpeg)" >&2; exit 1; }
command -v ffprobe >/dev/null || { echo "error: ffprobe not found (brew install ffmpeg)" >&2; exit 1; }
[[ -f "$IN" ]] || { echo "error: $IN not found (run scripts/gen-testvideo.sh first)" >&2; exit 1; }

if compgen -G "$OUT_DIR/*.ts" >/dev/null && [[ "${FORCE:-0}" != "1" ]]; then
  echo "$OUT_DIR already has segments (set FORCE=1 to recut)"
  exit 0
fi

tmp="$OUT_DIR.tmp.$$"
trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp"

ffmpeg -hide_banner -loglevel error -i "$IN" -map 0:v -c copy \
  -f segment -segment_time "$SEGMENT_SECONDS" -segment_format mpegts \
  -reset_timestamps 1 "$tmp/seg_%03d.ts"

# Every segment must be SEGMENT_SECONDS long (within one frame).
n=0
for f in "$tmp"/seg_*.ts; do
  dur=$(ffprobe -v error -show_entries format=duration -of csv=p=0 "$f")
  if ! awk -v d="$dur" -v want="$SEGMENT_SECONDS" 'BEGIN { exit !(d > want - 0.05 && d < want + 0.05) }'; then
    echo "error: $(basename "$f") is ${dur}s, want ${SEGMENT_SECONDS}s" >&2
    exit 1
  fi
  n=$((n + 1))
done

rm -rf "$OUT_DIR"
mv "$tmp" "$OUT_DIR"
trap - EXIT
echo "Wrote $n segments of ${SEGMENT_SECONDS}s to $OUT_DIR ($(du -sh "$OUT_DIR" | cut -f1))"
