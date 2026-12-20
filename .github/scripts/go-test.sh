#!/usr/bin/env bash
# Run `go test`, keep the JSON events for test-report.sh, and print the usual
# verbose log.
#
#   go-test.sh <name> <go test args...>
set -euo pipefail # pipefail: a failed go test must fail the step, not just the pipe

name=$1
shift
results="$RUNNER_TEMP/test-results"
mkdir -p "$results"

go test -json "$@" | tee "$results/$name.json" |
  jq --unbuffered -Rrj '. as $line | (fromjson? // {Output: ($line + "\n")}) | .Output // empty'
