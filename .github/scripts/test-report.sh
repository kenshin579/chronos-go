#!/usr/bin/env bash
# Render the results saved by go-test.sh as Markdown on stdout.
#
#   test-report.sh <results-dir>
#
# The results may come from a fork, so nothing in them is trusted: counts are
# computed here, and names and output are HTML-escaped inside <pre>, where
# GitHub renders neither Markdown nor @mentions.
set -euo pipefail

dir=$1

# Summarize one module's events as a JSON object.
summarize() { # <label> <file>
  if [ ! -s "$2" ]; then
    jq -n --arg label "$1" '{label: $label, ran: false}'
    return
  fi
  jq -nR --arg label "$1" '
    def short: sub("^github\\.com/kenshin579/"; "");
    # Keep both ends: a timeout says what hung first, a failed assertion comes last.
    def clip: if length > 2000 then .[:800] + "\n…\n" + .[-1200:] else . end;

    [inputs | fromjson? | objects] as $events
    | [$events[] | select((.Package | type) == "string")] as $pkg
    | [$pkg[] | select((.Test | type) == "string")] as $test
    | [$test[] | select(.Action == "fail") | {Package, Test}] as $failed
    | [$failed[] | select(. as $f | any($failed[];
        .Package == $f.Package and (.Test | startswith($f.Test + "/"))) | not)] as $leaves
    # A build error, a panic outside a test or a timeout fails the package without
    # failing a test.
    | [$pkg[] | select(.Action == "fail" and .Test == null) | .Package
        | select(. as $p | any($failed[]; .Package == $p) | not)] as $broken
    | def top($action): [$test[] | select(.Action == $action and (.Test | contains("/") | not))];
    {
      label: $label,
      ran: ($pkg | length > 0),
      passed: (top("pass") | length),
      failed: ((top("fail") | length) + ($broken | length)),
      skipped: (top("skip") | length),
      seconds: ([$pkg[] | select(.Test == null) | .Elapsed | numbers] | add // 0),
      failures: (
        [$leaves[] | . as $f | {
          title: "\($f.Package | short) \($f.Test)",
          output: ([$test[] | select(.Action == "output" and .Package == $f.Package and .Test == $f.Test)
            | .Output | strings] | add // "")
        }] + [$broken[] | . as $p | {
          title: "\($p | short) (package failed)",
          output: ([$events[] | select(
              (.Action == "output" and .Package == $p)
              or (.Action == "build-output" and ((.ImportPath | strings) // "" | split(" ")[0]) == $p))
            | .Output | strings] | add // "")
        }] | map(.output |= clip)),
      skips: [top("skip")[] | "\(.Package | short) \(.Test)"]
    }' <"$2"
}

{
  summarize "core" "$dir/core.json"
  summarize "contrib/prometheus" "$dir/prometheus.json"
  summarize "contrib/webui" "$dir/webui.json"
} | jq -rs '
  def duration: round | if . >= 60 then "\(. / 60 | floor)m \(. % 60)s" else "\(.)s" end;
  def more($n): if length > $n then .[:$n] + ["… and \(length - $n) more"] else . end;

  [.[].failures // [] | .[]] as $failures
  | [.[].skips // [] | .[]] as $skips
  | "| Module | Passed | Failed | Skipped | Time |",
    "|---|---:|---:|---:|---:|",
    (.[] | if .ran
      then "| \(.label) | \(.passed) | \(.failed) | \(.skipped) | \(.seconds | duration) |"
      else "| \(.label) | did not run | | | |" end),
    (if $failures != [] then
      "", "**Failed**", "",
      ($failures[:10][] | "<pre>\("\(.title)\n\n\(.output)" | @html)</pre>", ""),
      (if ($failures | length) > 10 then "… and \(($failures | length) - 10) more, see the run log." else empty end)
    else empty end),
    (if $skips != [] then
      "", "<details><summary>Skipped (\($skips | length))</summary>", "",
      "<pre>\($skips | more(50) | join("\n") | @html)</pre>", "", "</details>"
    else empty end)
'
