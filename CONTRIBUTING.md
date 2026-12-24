# Contributing

This page is for people who build Flink Quest. Learners do not need it.

## A level

| File | What it holds |
|---|---|
| `levels/<level>/level.yaml` | the SLA, and each quest's goal, run, failures, and SLOs |
| `levels/<level>/<program>/` | a starter job: a Gradle subproject with one jar |
| `levels/<level>/NOTES.md` | the questions learners answer |
| `docs/levels/<level>.md` | the guide |
| `spoilers/<level>.yaml` | hints and reviews |
| `solutions/<level>/` on the branch `solutions` | `final`, wrong variants, and `expect.txt` |

`go test ./internal/quest` checks that these agree: every heading a quest names exists, every `TODO(L5-2a)` belongs to a quest and step, every SLI is known.

**Quest IDs never change.** Learners' records are keyed by them.

## Is it fair?

`solutions/<level>/expect.txt` lists what CI plays:

```
# variant     quest  want  misses
starter       L5-2   fail  completed
nostate       L5-2   fail  wrong_results
final         L5-2   pass
final         unit   pass
```

A failing variant names the SLI it must miss. Failing for another reason proves nothing. `unit` runs the level's unit tests.

```bash
gh workflow run levels.yml -f levels=L5,L6           # play levels in CI
gh workflow run levels.yml -f levels=L5 -f quests=L5-4
scripts/verify-level.sh L5-survive-the-crash L5-4    # the same, in a Codespace with solutions/ checked out
```

A push to `main` plays the levels it can affect (`scripts/ci-levels.sh`). `[skip levels]` in the commit message plays none.

## A new kind of quest

Most need only an answer key in `internal/truth`: a function from the ledger to the wanted results, with a test. Name it in `Funcs`, and use it as `truth:` in `level.yaml`. New failures go into `play.chaos` in `internal/quest/run.go` and into `ChaosActions`.

## Titles

Commits and pull requests follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/), with a level as scope where it fits: `fix(L6): shorten the checkpoint interval`.

## Versions

Flink's version is in `gradle/libs.versions.toml`, `k8s/flink.yaml`, `k8s/flink-lake/Dockerfile`, and `scripts/cluster.sh`; the connectors must exist for it. After changing the operator's version in `scripts/cluster.sh`, run `scripts/render-operator.sh`.
