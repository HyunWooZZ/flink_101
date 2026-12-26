# Flink Quest

Learn Apache Flink by keeping a game studio's streaming jobs right while machines die.

You join **Partition Studio** as the engineer who owns its streaming jobs. Game servers emit thousands of events: logins, matches, purchases. Your jobs turn them into totals, alerts, and tables while the game injects real failures: TaskManagers and JobManagers crash, partitions go quiet, events arrive late, one player gets all the traffic, and a new version ships in the middle of the evening. A referee compares what the game produced with what your job wrote, and grades you against explicit [SLAs and SLOs](docs/slo.md).

- **Book + today's practice.** Levels follow *Stream Processing with Apache Flink* (Hueske and Kalavri) chapter by chapter, then add what changed since 2019: the new source and sink APIs, unaligned checkpoints, the Kubernetes operator, Flink SQL, Flink CDC, Iceberg.
- **You write the code, without AI.** Starter jobs in Java (and SQL, configuration, and Kubernetes resources later) with `TODO`s, and hints that point to concepts and official docs.
- **Real failures, real cluster.** Flink runs on Kubernetes (k3s), and boss fights kill its machines while your job runs.
- **Fast feedback first.** The jobs of L1 to L9 have unit tests that run on your own machine in seconds, without the lab. `quest check` runs them too.
- **From one line to a whole job.** Early missions change a line or two. L4, L8, and L9 ask for functions with their own state, and before the raid you write a job from an empty directory, tests included.

This is the sister course of [Kafka Quest](https://github.com/HyunWooZZ/kafka_101). You need to know what a topic, a partition, a key, and an offset are; its Act 1 teaches that.

> **Status:** all 16 levels are playable, and CI has proven that they are fair. Nobody has played them yet, so expect rough edges in guides and hints: [STATUS.md](STATUS.md).

## Start

1. Open this repository in **GitHub Codespaces** (Code → Codespaces → Create). Pick the 4-core machine.
2. Wait for the setup to finish. The first start takes a few minutes while images download.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest status          # levels and progress
quest show            # what to do now: the quest you are on
```

`quest show` says what counts as passing and what to do, step by step, and links to the quest's web page: the same steps with pictures, commands, and background. Then run `quest check <quest>`.

**Guides:** <https://hyunwoozz.github.io/flink_101/> (also in [`docs/`](docs/)). Read them there, outside the Codespace, to save its hours.

## Commands

| Command | What it does |
|---|---|
| `quest status` | Levels, quests, score |
| `quest show [id]` | A quest on one screen, and a link to its web page; without an ID, the quest you are on. `--full` adds the reading, the prediction's question, the SLA, and why each SLO has its target |
| `quest check <id>` | Build your job, run it, inject failures, and grade it |
| `quest hint <id>` | Reveal the next hint (costs points when you pass) |
| `quest reset <level>` | Restore a level's starter code (`--notes` resets notes too) |
| `quest doctor` | Diagnose the lab |
| `quest pledge` | Declare a no-AI run |
| `quest save` | Commit your record (`record/`) to push to your own repository |
| `make test L=L5` | Run a level's unit tests, without the lab |
| `make up` / `make down` / `make status` | Start, delete, inspect the lab |
| `make stop C=lakehouse` | Free the memory of what only L11 needs (`C=operator`: L12); `quest check` starts it again |
| `make clean-images` | Delete the Docker images the lab built, after `make down` |
| `make flink-sql` | Open Flink's SQL client |

## How it works

```
quest ──(kills TaskManagers and JobManagers, upgrades your job)──┐
                                                                 ▼
game servers (quest) ──▶ Kafka ──▶ your job on Flink (k3s) ──▶ Kafka / Iceberg
      │ ledger: what was sent            │ checkpoints: RustFS       │
      └──────────────────▶ referee ◀─────┴───────────────────────────┘
                              │
                       SLIs vs SLOs → score
```

CI does not grade learners. It plays the levels to check that each one is fair: the starter code must fail, wrong variants must fail, and the reference solution must pass. Reference solutions live on the `solutions` branch. Look only after you pass.

## Levels

See the [level map](docs/curriculum.md) ([한국어](docs/ko/curriculum.md)) and the [design](docs/design.md) ([한국어](docs/ko/design.md)).
