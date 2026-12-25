#!/usr/bin/env bash
# Plays a level end to end with known code variants and checks that each
# quest passes or fails as expected. Used by CI to prove a level is fair:
# the starter code must fail, and the reference solution must pass.
#
#   scripts/verify-level.sh <level-dir-name> [quests]
#                           e.g. L5-survive-the-crash, or L5-survive-the-crash L5-4,unit
#
# With quests (comma-separated), only their expectations are played.
# Expectations live in solutions/<level>/expect.txt, one per line:
#   <variant> <quest-id>|unit pass|fail [<sli>]
# A failing variant should name an SLI it must miss: failing for another
# reason would prove nothing about the level. "build" means the run does not
# start (it does not compile, or Flink refuses it).
# Variant "starter" is the code as shipped. Any other variant is a directory
# solutions/<level>/<variant>/ whose files are copied over levels/<level>/.
# If the variant has a setup.sh, it runs first and is not copied (the raid
# collects other levels' solutions this way). Files that a variant adds stay
# for the ones after it: a level whose starter has no such file lists starter
# first (L16-5).
set -euo pipefail

LEVEL="$1"
QUESTS="${2:-}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LEVEL_DIR="$ROOT/levels/$LEVEL"
SOL_DIR="$ROOT/solutions/$LEVEL"
cd "$ROOT"

# Answers every NOTES.md section so the run is not blocked on predictions.
fill_notes() {
  sed -i.bak -E 's/^(## .+)$/\1\n\nfilled by verify-level.sh\n/' "$LEVEL_DIR/NOTES.md"
  rm -f "$LEVEL_DIR/NOTES.md.bak"
}

# expectations prints the lines to play: all, or those of QUESTS.
expectations() {
  awk -v only="$QUESTS" '
    BEGIN { n = split(only, q, ","); for (i = 1; i <= n; i++) pick[q[i]] = 1 }
    /^[[:space:]]*(#|$)/ { next }
    only == "" || ($2 in pick)' "$SOL_DIR/expect.txt"
}

# A level split into several CI jobs must not lose a quest between them.
sharded=$(awk -v l="$LEVEL" '$1 == l {gsub(",", "\n", $2); print $2}' scripts/ci-shards.txt)
if [[ -n "$sharded" ]]; then
  for q in $(QUESTS="" expectations | awk '{print $2}' | sort -u); do
    if ! grep -qxF "$q" <<<"$sharded"; then
      echo "::error::$q is in $LEVEL's expect.txt, but no job in scripts/ci-shards.txt plays it"
      exit 1
    fi
  done
fi
want_runs=$(expectations | wc -l)
if [[ $want_runs -eq 0 ]]; then
  echo "::error::$LEVEL has no expectations for quests '$QUESTS'"
  exit 1
fi

failures=0
ran=0

# report compares what a variant did with what it should do.
report() {
  if [[ "$3" == "$4" ]]; then
    echo "✅ $1 / $2: $3 as expected"
  else
    echo "::error::$1 / $2: got $3, want $4"
    failures=$((failures + 1))
  fi
}

# The loop reads expectations on fd 3 and every command gets /dev/null as
# stdin: a command that reads stdin (kubectl exec -i, for one) would
# otherwise swallow the remaining expectations and end the loop early.
while read -r variant quest want reason <&3; do
  ran=$((ran + 1))
  git checkout -q -- "levels/$LEVEL"
  if [[ "$variant" != "starter" ]]; then
    # Without the solutions' own times: two variants of the same size, checked
    # out in the same second, look like the same file to rsync and to Gradle,
    # which then plays the variant before this one again.
    rsync -a --checksum --no-times --exclude setup.sh "$SOL_DIR/$variant/" "$LEVEL_DIR/"
    if [[ -f "$SOL_DIR/$variant/setup.sh" ]]; then
      echo "::group::$variant / $quest setup.sh"
      bash -euo pipefail "$SOL_DIR/$variant/setup.sh" </dev/null
      echo "::endgroup::"
    fi
  fi
  fill_notes

  # Quest "unit" is the level's own unit tests: every job's src/test.
  if [[ "$quest" == unit ]]; then
    tasks=()
    for f in "$LEVEL_DIR"/*/build.gradle.kts; do
      [[ -f "$f" ]] && tasks+=(":levels:$LEVEL:$(basename "$(dirname "$f")"):test")
    done
    echo "::group::$variant / unit tests (want $want)"
    if ./gradlew --console=plain "${tasks[@]}" </dev/null; then got=pass; else got=fail; fi
    echo "::endgroup::"
    report "$variant" unit "$got" "$want"
    continue
  fi

  echo "::group::$variant / $quest (want $want)"
  set +e
  rm -f ".quest/runs/$quest/missed.txt"
  bin/quest check "$quest" </dev/null
  code=$?
  set -e
  echo "::endgroup::"

  case "$code" in
    0) got=pass ;;
    2) got=fail ;;
    *) echo "::error::$variant / $quest: quest exited with $code (environment error)"; exit 1 ;;
  esac
  if [[ "$got" == fail && "$want" == fail && -n "$reason" ]]; then
    missed=$(cat ".quest/runs/$quest/missed.txt" 2>/dev/null || echo build)
    if ! grep -qxF "$reason" <<<"$missed"; then
      got="fail for another reason ($(tr '\n' ' ' <<<"$missed"))"
      want="fail on $reason"
    fi
  fi
  report "$variant" "$quest" "$got" "$want"
done 3< <(expectations)

git checkout -q -- "levels/$LEVEL"
if [[ $ran -ne $want_runs ]]; then
  echo "::error::ran $ran of $want_runs expectations"
  exit 1
fi
exit $((failures > 0))
