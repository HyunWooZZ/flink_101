#!/usr/bin/env bash
# Picks the levels CI must verify and prints them as a JSON array, so each
# run starts clusters only for levels a change can affect.
#
#   scripts/ci-levels.sh <base-ref> [head-ref]   levels affected by base..head
#   scripts/ci-levels.sh --list <a,b|all>        named levels, checked to exist
#   scripts/ci-levels.sh --files < paths         levels affected by these paths
#
# Rules for a changed file:
#   levels/<L>/...                     level L (and the raid, if it replays L)
#   docs, spoilers, *.md, tests, the   nothing: they change no grading, and the
#   brief, CI scripts, dev container   test job checks them
#   what only one component's levels   those levels
#   use (operator, lakehouse, SQL)
#   anything else                      every level
# An empty or unknown base (a new branch) also means every level.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ALL=()
for d in "$ROOT"/levels/*/; do ALL+=("$(basename "$d")"); done

json() {
  if [ $# -eq 0 ]; then echo '[]'; return; fi
  printf '%s\n' "$@" | sort -u | jq -Rsc 'split("\n") | map(select(length > 0))'
}

# having prints the levels whose level.yaml matches a pattern.
having() {
  local l
  for l in "${ALL[@]}"; do
    if grep -qE "$1" "$ROOT/levels/$l/level.yaml" 2>/dev/null; then echo "$l"; fi
  done
}

classify() {
  local picked=() f l
  while IFS= read -r f; do
    [ -n "$f" ] || continue
    case "$f" in
      *_test.go | */src/test/* | java/testkit/* | internal/quest/brief.go) ;;
      levels/*)
        l="${f#levels/}"; l="${l%%/*}"; picked+=("$l")
        # The raid replays these levels' jobs.
        case "$l" in
          L5-* | L6-* | L9-* | L13-*) picked+=(L16-the-raid) ;;
        esac ;;
      docs/* | spoilers/* | .vscode/* | *.md | mkdocs.yml | LICENSE | .gitignore | .gitattributes | .devcontainer/* | .github/*) ;;
      scripts/ci-* | scripts/lab-smoke.sh | scripts/check-title.sh | scripts/render-operator.sh | cmd/loggen/*) ;;
      k8s/operator.yaml | k8s/app-rest.yaml | internal/quest/operator.go)
        for l in $(having '^needs:.*operator'); do picked+=("$l"); done ;;
      k8s/flink-lake/* | k8s/postgres.yaml | k8s/lakekeeper.yaml | internal/lake/* | internal/quest/cdc.go)
        for l in $(having '^needs:.*lakehouse'); do picked+=("$l"); done ;;
      java/sqlrunner/*)
        for l in $(having '^ +script:'); do picked+=("$l"); done ;;
      internal/profiles/*)
        for l in $(having '^ +service:'); do picked+=("$l"); done ;;
      *)
        echo "$f is shared: verifying every level" >&2
        json "${ALL[@]}"
        return ;;
    esac
  done
  # A deleted level has nothing left to verify.
  local existing=()
  for l in ${picked[@]+"${picked[@]}"}; do
    if [ -d "$ROOT/levels/$l" ]; then existing+=("$l"); fi
  done
  json ${existing[@]+"${existing[@]}"}
}

case "${1:-}" in
  --list)
    if [ "${2:-all}" = all ]; then json "${ALL[@]}"; exit 0; fi
    picked=()
    IFS=',' read -ra names <<<"$2"
    for n in "${names[@]}"; do
      n="$(echo "$n" | xargs)"
      [ -n "$n" ] || continue
      # L5 is short for L5-survive-the-crash.
      match=$(printf '%s\n' "${ALL[@]}" | grep -E "^$n(-|$)" || true)
      [ -n "$match" ] || { echo "unknown level: $n (have: ${ALL[*]})" >&2; exit 1; }
      picked+=("$match")
    done
    json "${picked[@]}" ;;
  --files) classify ;;
  *)
    base="${1:-}"
    if [ -z "$base" ] || ! git -C "$ROOT" cat-file -e "$base^{commit}" 2>/dev/null; then
      echo "no usable base ($base): verifying every level" >&2
      json "${ALL[@]}"
      exit 0
    fi
    git -C "$ROOT" diff --name-only "$base" "${2:-HEAD}" | classify ;;
esac
