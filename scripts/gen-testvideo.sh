#!/usr/bin/env bash
# Generate the synthetic camera video used by the fake cameras and tests.
#
# Output is a 720p H.264 MPEG-TS test pattern with a built-in seconds counter,
# so playback checks can read the time straight off the frame. It is encoded
# the way IP cameras usually are: a fixed keyframe interval (GOP), no scene-cut
# keyframes, and no B-frames. A fixed GOP matters because ffmpeg can only cut
# segments on keyframes; with keyframes every 2 s, 4 s segments come out 4 s long.
#
# Usage: scripts/gen-testvideo.sh [output]      (default: testdata/sample.ts)
# Env:   DURATION=60  FPS=30  GOP_SECONDS=2  SIZE=1280x720  BITRATE=1500k  NOISE=12  FORCE=1
set -euo pipefail

OUT="${1:-testdata/sample.ts}"
DURATION="${DURATION:-60}"
FPS="${FPS:-30}"
GOP_SECONDS="${GOP_SECONDS:-2}"
SIZE="${SIZE:-1280x720}"
BITRATE="${BITRATE:-1500k}"
# Temporal noise, like sensor grain. A clean test pattern compresses to well
# under half the target bitrate, which would make segments unrealistically
# small and flatter every throughput benchmark.
NOISE="${NOISE:-12}"
GOP_FRAMES=$((FPS * GOP_SECONDS))

for tool in ffmpeg ffprobe; do
  command -v "$tool" >/dev/null || { echo "error: $tool not found (brew install ffmpeg)" >&2; exit 1; }
done

if [[ -f "$OUT" && "${FORCE:-0}" != "1" ]]; then
  echo "$OUT already exists (set FORCE=1 to regenerate)"
  exit 0
fi

mkdir -p "$(dirname "$OUT")"
tmp="$OUT.tmp.$$"
trap 'rm -f "$tmp"' EXIT

echo "Encoding ${DURATION}s ${SIZE}@${FPS}fps, keyframe every ${GOP_SECONDS}s -> $OUT"
ffmpeg -hide_banner -loglevel error -y \
  -f lavfi -i "testsrc=size=${SIZE}:rate=${FPS}:duration=${DURATION}" \
  -vf "noise=alls=${NOISE}:allf=t" \
  -c:v libx264 -preset veryfast -profile:v main -pix_fmt yuv420p \
  -b:v "$BITRATE" -maxrate "$BITRATE" -bufsize "$((2 * ${BITRATE%k}))k" \
  -g "$GOP_FRAMES" -keyint_min "$GOP_FRAMES" -sc_threshold 0 -bf 0 \
  -an -f mpegts "$tmp"

# Check that every keyframe is exactly GOP_SECONDS after the previous one.
ffprobe -v error -select_streams v:0 -skip_frame nokey \
  -show_entries frame=pts_time -of csv=p=0 "$tmp" |
  awk -v gop="$GOP_SECONDS" '
    { t = $1 + 0; if (NR > 1 && (t - prev - gop > 0.01 || gop - (t - prev) > 0.01)) {
        printf "error: keyframe gap %.3fs at %.3fs, want %ss\n", t - prev, t, gop > "/dev/stderr"; bad = 1 }
      prev = t; n++ }
    END { if (n < 2) { print "error: fewer than 2 keyframes" > "/dev/stderr"; exit 1 }
          if (bad) exit 1
          printf "Verified %d keyframes, %ss apart\n", n, gop }'

mv "$tmp" "$OUT"
trap - EXIT
size=$(wc -c <"$OUT" | tr -d ' ')
echo "Wrote $OUT ($((size / 1024)) KiB, about $((size / DURATION / 1024)) KiB/s)"
