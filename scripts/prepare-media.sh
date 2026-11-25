#!/usr/bin/env bash
# Re-encode the Big Buck Bunny source to the fixed-GOP profile used by the relay.
#
#   video: H.264 High, 2 s closed GOPs (48 frames @ 24 fps), no B-frames (PTS == DTS)
#   audio: AAC-LC stereo 48 kHz 128 kb/s, padded/trimmed to the exact video duration
#
# Big Buck Bunny (c) copyright 2008, Blender Foundation / www.bigbuckbunny.org
# Licensed under CC-BY 3.0.
#
# Usage: scripts/prepare-media.sh [source] [output]
set -euo pipefail

SRC="${1:-media/big_buck_bunny_1080p_h264.mov}"
OUT="${2:-media/bbb_1080p.mp4}"
GOP=48 # 2 x 24 fps

[[ -f "$SRC" ]] || { echo "source not found: $SRC" >&2; exit 1; }

DUR=$(ffprobe -v error -select_streams v:0 -show_entries stream=duration \
  -of default=noprint_wrappers=1:nokey=1 "$SRC")
[[ "$DUR" =~ ^[0-9]+(\.[0-9]+)?$ ]] || { echo "bad duration: '$DUR'" >&2; exit 1; }

echo "source video duration: ${DUR}s"

ffmpeg -hide_banner -y -i "$SRC" \
  -map 0:v:0 -map 0:a:0 \
  -c:v libx264 -profile:v high -g "$GOP" -keyint_min "$GOP" -sc_threshold 0 -bf 0 \
  -c:a aac -b:a 128k -ar 48000 -ac 2 \
  -af "apad=whole_dur=${DUR},atrim=end=${DUR}" \
  "$OUT"

echo
echo "== stream durations (should differ by < ~21 ms) =="
ffprobe -v error -show_entries stream=codec_type,duration -of compact "$OUT"

echo
echo "== B-frames (has_b_frames should be 0) =="
ffprobe -v error -select_streams v:0 -show_entries stream=has_b_frames -of compact "$OUT"

echo
echo "== GOP structure (keyframe spacing in frames) =="
# Packet flags avoid a full decode. Each video packet is one frame; count frames between keyframes.
ffprobe -v error -select_streams v:0 -show_entries packet=flags -of csv=p=0 "$OUT" |
  awk -v gop="$GOP" '
    /K/ { if (n) { sizes[n]++; if (n != gop) bad++ } ; keys++; n = 0 }
        { n++ }
    END {
      last = n
      printf "keyframes: %d, last GOP: %d frames\n", keys, last
      for (s in sizes) printf "  %d-frame GOPs: %d\n", s, sizes[s]
      if (bad) { printf "WARNING: %d GOP(s) not %d frames\n", bad, gop; exit 1 }
      print "OK: all full GOPs are " gop " frames"
    }'
