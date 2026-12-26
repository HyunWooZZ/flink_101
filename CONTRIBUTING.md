# Contributing

This page is for people who build Flink Quest. Learners do not need it.

## A level

| File | What it holds |
|---|---|
| `levels/<level>/level.yaml` | the SLA, and each quest's goal, run, failures, and SLOs |
| `levels/<level>/<program>/` | a starter job: a Gradle subproject with one jar |
| `levels/<level>/NOTES.md` | the questions learners answer |
| `docs/levels/<level>.md` | the guide |
| `docs/quests/<quest>.md` | the quest's web page, made from the files above: never edit it |
| `spoilers/<level>.yaml` | hints and reviews |
| `solutions/<level>/` on the branch `solutions` | `final`, wrong variants, and `expect.txt` |

`go test ./internal/quest` checks that these agree: every heading a quest names exists, every `TODO(L5-2a)` belongs to a quest and step, every SLI is known.

**Quest IDs never change.** Learners' records are keyed by them. A quest that is added later gets the next number, wherever it stands in `level.yaml`: that file's order is the learner's order.

**A boss asks for something new.** If it plays the same job as the mission, the mission's solution is one of its wrong variants in `expect.txt`.

**Notes get a review.** Tutorials, explorations, and quizzes cannot be graded, so `spoilers/` says what learners could have found. An exploration that compares runs names them under `compare:`, and quest checks that they were played.

## Pages and pictures

Every quest has a web page, and `quest show` is its short version. A new page needs a line in `mkdocs.yml`.

**Pictures.** `docs/figures/*.go` draws two kinds: **order** (`New`, one row per actor, time from left to right) and **structure** (`NewMap`, one row per place or case). Red is where it goes wrong. Put a picture into the guide with an alternative text and a numbered list right below it, one item per number. A quest's page shows the pictures of the sections in its `read` list; a section that no quest reads names one with `<!-- pictures for L4-2 -->` below its heading. A picture shows the problem and the mechanism, never a quest's solution.

```bash
go test ./docs/figures -update                                 # draw the .svg files again
go test ./internal/quest -run TestQuestPages -update           # write docs/quests again
```

The tests check that nothing in a picture overlaps, that pages and pictures are current, and that a page gives away no hint. On the site, `docs/assets/pictures.js` enlarges a picture on a click and gives it the colors of the light/dark button.

## Is it fair?

`solutions/<level>/expect.txt` lists what CI plays:

```
# variant     quest  want  misses
starter       L5-2   fail  completed
nostate       L5-2   fail  wrong_results
final         L5-2   pass
final         unit   pass
```

A failing variant names the SLI it must miss. Failing for another reason proves nothing. `unit` runs the level's unit tests, and `build` stands for a job that does not compile or does not exist.

```bash
gh workflow run levels.yml -f levels=L5,L6           # play levels in CI
gh workflow run levels.yml -f levels=L5 -f quests=L5-4
scripts/verify-level.sh L5-survive-the-crash L5-4    # the same, in a Codespace with solutions/ checked out
```

On any other branch, CI takes the solutions from the branch `solutions-<branch>` if there is one, so a level and its solution can change together before either is merged.

A push to `main` plays the levels it can affect (`scripts/ci-levels.sh`), but none if its pull request was up to date with `main` and passed with the same files (`scripts/ci-plan.sh`). `[skip levels]` in the commit message plays none.

## A new kind of quest

Most need only an answer key in `internal/truth`: a function from the ledger to the wanted results, with a test. Name it in `Funcs`, and use it as `truth:` in `level.yaml`. New failures go into `play.chaos` in `internal/quest/run.go` and into `ChaosActions`.

Besides the usual run there are `kind: operator` (L12), `kind: cdc` (L11), `kind: backfill` (the traffic is over before the job starts, L7-6), and `blank: true` (the learner creates the program, L16-5).

## Titles

Commits and pull requests follow [Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/), with a level as scope where it fits: `fix(L6): shorten the checkpoint interval`.

## Versions

Flink's version is in `gradle/libs.versions.toml`, `k8s/flink.yaml`, `k8s/flink-lake/Dockerfile`, and `scripts/cluster.sh`; the connectors must exist for it. After changing the operator's version in `scripts/cluster.sh`, run `scripts/render-operator.sh`.
