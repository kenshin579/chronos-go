#!/usr/bin/env bash
# Post the test report on the pull request a workflow run belongs to, updating the
# comment from the previous run if there is one.
#
#   comment-test-results.sh <results-dir>
#
# Pass/fail and the pull request number come from GitHub, not from the results:
# a fork can put anything in those.
set -euo pipefail

marker='<!-- test-results -->'

# workflow_run carries no pull request number, so look it up by branch. Matching
# the commit too drops a run that a newer push has already replaced.
pr=$(gh api --method GET "repos/$REPO/pulls" -f state=open -f head="$HEAD_OWNER:$HEAD_BRANCH" |
  jq -r --arg sha "$HEAD_SHA" 'map(select(.head.sha == $sha))[0].number // empty')
if [ -z "$pr" ]; then
  echo "No open pull request is at $HEAD_SHA, nothing to comment on."
  exit 0
fi

body=$(mktemp)
{
  echo "$marker"
  if [ "$CONCLUSION" = success ]; then
    echo "### ✅ Lint and Test passed"
  else
    echo "### ❌ Lint and Test failed"
  fi
  echo
  echo "\`${HEAD_SHA:0:7}\` · [run log]($RUN_URL)"
  echo
  if [ "$CONCLUSION" != success ]; then
    gh api "repos/$REPO/actions/runs/$RUN_ID/jobs" |
      jq -r '[.jobs[].steps[] | select(.conclusion == "failure").name]
        | if . == [] then empty else "Failed steps:", "<pre>\(join("\n") | @html)</pre>", "" end'
  fi
  "$(dirname "$0")/test-report.sh" "$1"
} >"$body"

comment=$(gh api --paginate "repos/$REPO/issues/$pr/comments" |
  jq -rs --arg marker "$marker" 'add // []
    | map(select(.user.login == "github-actions[bot]" and (.body | startswith($marker))))[0].id // empty')
if [ -n "$comment" ]; then
  gh api --method PATCH "repos/$REPO/issues/comments/$comment" -F body=@"$body" --jq .html_url
else
  gh api --method POST "repos/$REPO/issues/$pr/comments" -F body=@"$body" --jq .html_url
fi
