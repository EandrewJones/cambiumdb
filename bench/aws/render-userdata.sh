#!/bin/bash
# Renders userdata.sh with the run's parameters.
#   STD_BUCKET    S3 Standard bucket (also receives artifacts and results)  required
#   EXP_BUCKET    S3 Express directory bucket (name ends in --x-s3)         required
#   REGION        default us-west-2
#   WATCHDOG_SECS default 5400
# Writes to stdout, or to the path in $1. Never commit the output; the pattern
# bench/aws/*.rendered.sh is gitignored.
set -euo pipefail

: "${STD_BUCKET:?set STD_BUCKET}"
: "${EXP_BUCKET:?set EXP_BUCKET}"
REGION=${REGION:-us-west-2}
WATCHDOG_SECS=${WATCHDOG_SECS:-5400}

case "$WATCHDOG_SECS" in ''|*[!0-9]*) echo "WATCHDOG_SECS must be a number" >&2; exit 2;; esac
case "$EXP_BUCKET" in *--x-s3) ;; *) echo "warning: EXP_BUCKET does not end in --x-s3; the demo will treat it as Standard" >&2;; esac

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
out=$(<"$here/userdata.sh")
out=${out//@STD@/$STD_BUCKET}
out=${out//@EXP@/$EXP_BUCKET}
out=${out//@REGION@/$REGION}
out=${out//@WATCHDOG@/$WATCHDOG_SECS}

if [ $# -ge 1 ]; then printf '%s\n' "$out" > "$1"; else printf '%s\n' "$out"; fi
