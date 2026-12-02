#!/usr/bin/env bash
# Fails if any tracked file looks like it leaks private infrastructure details.
# Run from anywhere inside the repo: bash bench/aws/check-public.sh
set -u
cd "$(git rev-parse --show-toplevel)"

# Patterns are assembled from pieces so this script never matches itself.
old_prefix="grove""fs-bench"
arn_prefix="arn:""aws"
account_id='(^|[^0-9A-Za-z])[0-9]{12}([^0-9A-Za-z]|$)'
# A literal bucket name: at least one name character directly before the suffix,
# so a wildcard such as `*--x-s3` in prose does not count.
express_name='[a-z0-9][a-z0-9.-]*--x''-s3'

fail=0
scan() { # label, grep-mode flags, pattern, [git pathspec excludes...]
  local label=$1 flags=$2 pattern=$3; shift 3
  local hits rc
  # shellcheck disable=SC2086
  hits=$(git grep -nI $flags -e "$pattern" -- . "$@")
  rc=$?
  if [ "$rc" -ge 2 ]; then
    echo "FAIL: git grep errored (status $rc) while scanning for: $label" >&2
    fail=1
  elif [ -n "$hits" ]; then
    echo "FAIL: $label" >&2
    # Print locations only, never the matching text.
    echo "$hits" | cut -d: -f1,2 | sed 's/^/  /' >&2
    fail=1
  fi
}

scan "old bench-bucket prefix" -E "$old_prefix"
scan "12-digit number (account id?)" -E "$account_id"
# The plan document names the pattern it asks for; it holds no ARN.
scan "ARN" -E "$arn_prefix" ':(exclude)docs/superpowers/plans/2026-12-02-slice-1-hardening.md'
# Controller ruling R1: the Express suffix is legitimate in the S3 backend, the
# opt-in tests, docs, and this directory's README. Anywhere else it is a bucket name.
scan "literal Express bucket name" -E "$express_name" \
  ':(exclude)crates/storage/src/s3.rs' \
  ':(exclude)crates/*/tests/*' \
  ':(exclude)docs/*' \
  ':(exclude)bench/aws/README.md'

# Optional: the run's real bucket names. No path is exempt, docs/ included, and
# untracked (but not ignored) files are scanned too.
for name in "${STD_BUCKET:-}" "${EXP_BUCKET:-}"; do
  [ -n "$name" ] && scan "the run's bucket name (value hidden)" "-F --untracked" "$name"
done

if [ "$fail" -eq 0 ]; then echo "check-public: ok"; fi
exit "$fail"
