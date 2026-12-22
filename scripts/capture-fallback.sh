#!/usr/bin/env bash
# Saves one real response from the OpenSky Network so the pipeline can be demonstrated without internet.
#
# Usage:
#   ./scripts/capture-fallback.sh
#   OUT_DIR=/tmp/captures ./scripts/capture-fallback.sh
#
# The course document accepts either this or the NiFi InvokeHTTP to PutFile flow. Both save the same thing:
# the unmodified body of one real response, with the URL and the capture time written next to it.
#
# OpenSky anonymous allowance: 400 credits per day, this bounding box costs 1 credit per call. Do not run
# this in a loop.

set -euo pipefail

URL="${URL:-https://opensky-network.org/api/states/all?lamin=29.5&lomin=30&lamax=32&lomax=33}"
OUT_DIR="${OUT_DIR:-$(cd "$(dirname "$0")/.." && pwd)/data/fallback}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_FILE="$OUT_DIR/opensky-states-$STAMP.json"
USER_AGENT="${USER_AGENT:-nile-delta-flights-course-project/1.0 (student project)}"

mkdir -p "$OUT_DIR"

echo "requesting : $URL"
echo "saving to  : $OUT_FILE"

HTTP_CODE="$(curl -sS --max-time 60 -A "$USER_AGENT" -H 'Accept: application/json' \
  -o "$OUT_FILE.tmp" -w '%{http_code}' "$URL")"

if [ "$HTTP_CODE" != "200" ]; then
  rm -f "$OUT_FILE.tmp"
  echo "the source answered HTTP $HTTP_CODE, nothing was saved" >&2
  echo "keep the fallback you already have, or try again later" >&2
  exit 1
fi

mv "$OUT_FILE.tmp" "$OUT_FILE"

python3 - "$OUT_FILE" "$URL" <<'PY'
import json, sys

path, url = sys.argv[1], sys.argv[2]
with open(path, encoding="utf-8") as handle:
    document = json.load(handle)

states = document.get("states") or []
print("saved          : %s" % path)
print("requested url  : %s" % url)
print("snapshot time  : %s (epoch seconds)" % document.get("time"))
print("records        : %d" % len(states))
print("on the ground  : %d" % sum(1 for state in states if state[8] is True))
print("countries      : %s" % ", ".join(sorted({state[2] for state in states if state[2]})))
PY

echo
echo "record the URL and the capture time in data/fallback/README.md before committing the file"
