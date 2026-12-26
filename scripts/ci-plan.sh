#!/usr/bin/env bash
# Prints the levels a run of the workflow `levels` plays, as a JSON array, and
# says why on stderr. scripts/ci-levels.sh knows which files affect which levels.
#
#   workflow_dispatch  the levels asked for
#   pull_request       what the pull request changes against its base
#   push to main       nothing, if the commit message says [skip levels], or if a
#                      pull request brought exactly these files, was up to date
#                      with main, and passed with the solutions that are on
#                      `solutions` now. Otherwise what the push changed.
#
# Needs the full history (fetch-depth: 0), and from the environment: EVENT,
# INPUT (dispatch), BASE (pull request), BEFORE, SHA, MESSAGE, REPO, and
# GH_TOKEN (push).
set -euo pipefail

cd "$(dirname "$0")/.."

# solutions_merged succeeds if `solutions` has every file as the branch
# solutions-$1 changed it. The pull request was tested with that branch. If the
# branch is gone, it was merged.
solutions_merged() {
  local own="origin/solutions-$1" fork file
  git rev-parse -q --verify "$own" >/dev/null || return 0
  fork=$(git merge-base origin/solutions "$own") || return 1
  while IFS= read -r file; do
    git diff --quiet "$own" origin/solutions -- "$file" || return 1
  done < <(git diff --no-renames --name-only "$fork" "$own")
}

# played succeeds if the pull request that brought commit $SHA has already
# played the same files.
played() {
  local pr head branch runs
  pr=$(gh api "repos/$REPO/commits/$SHA/pulls" -q '[.[] | select(.merged_at)][0].number // empty') || return 1
  [ -n "$pr" ] || return 1
  read -r head branch < <(gh api "repos/$REPO/pulls/$pr" -q '"\(.head.sha) \(.head.ref)"') || return 1
  git fetch -q origin "refs/pull/$pr/head" || return 1
  [ "$(git rev-parse "$SHA^{tree}")" = "$(git rev-parse "$head^{tree}")" ] || return 1
  # Otherwise the pull request was tested on an older main.
  git merge-base --is-ancestor "$BEFORE" "$head" || return 1
  runs=$(gh run list -R "$REPO" --workflow levels.yml --commit "$head" --event pull_request \
    --json conclusion -q 'map(select(.conclusion == "success")) | length') || return 1
  [ "$runs" -gt 0 ] || return 1
  if ! solutions_merged "$branch"; then
    echo "#$pr passed, but solutions-$branch is not on solutions" >&2
    return 1
  fi
  echo "#$pr passed with exactly these files ($head): nothing to play" >&2
}

case "$EVENT" in
  workflow_dispatch) scripts/ci-levels.sh --list "${INPUT:-all}" ;;
  pull_request) scripts/ci-levels.sh "$BASE" HEAD ;;
  push)
    if [[ "${MESSAGE:-}" == *"[skip levels]"* ]]; then
      echo "the commit message says [skip levels]" >&2
      echo '[]'
    elif played; then
      echo '[]'
    else
      echo "playing what this push changed" >&2
      scripts/ci-levels.sh "$BEFORE" "$SHA"
    fi ;;
  *)
    echo "unknown event: $EVENT" >&2
    exit 2 ;;
esac
