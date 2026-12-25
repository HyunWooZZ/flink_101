# Design

> A learning game: you own the streaming jobs of a game studio, and keep their results right while machines die.
> As of December 2026. The engine and the principles come from the sister course [Kafka Quest](https://github.com/HyunWooZZ/kafka_101).
> 한국어: [설계](ko/design.md)

## 1. Principles

1. **A ledger grades.** `quest` plays the game servers and writes down every event Kafka accepted. From the ledger it computes what a correct job writes, and compares the learner's output with it, result by result.
2. **Failures happen, they are not described.** TaskManager and JobManager crashes, quiet partitions, late events, a slow service, a release in the middle of the evening.
3. **Starter code is wrong in a plausible way.** It compiles and runs, and contains a mistake that people really make.
4. **Learners write the code, without AI.** `TODO`s ask questions, hints point to concepts and official docs, reference solutions are on the `solutions` branch.
5. **CI proves that levels are fair.** Starter code and wrong variants must fail, reference solutions must pass, and a wrong variant must fail **on the SLI it is meant to miss**.
6. **A boss asks for something new.** Where both play the same job, the mission's solution is one of the wrong variants of the boss fight.
7. **What no run measures gets an answer.** Tutorials, explorations, and quizzes have reviews, and their points are added up apart from the measured ones.

## 2. Structure

```
quest ── crashes, upgrades from a savepoint ──┐
                                              ▼
game servers (quest) ─▶ Kafka ─▶ the learner's job (Flink on k3s) ─▶ Kafka / Iceberg
      │ ledger                    │ checkpoints: RustFS              │
      └────────▶ answer key (internal/truth) ─▶ comparison (internal/referee) ◀┘
```

| Package | Role |
|---|---|
| `internal/sim`, `gen`, `chaos`, `ledger` | the simulated players, the rate and the dials, the ledger; from Kafka Quest |
| `internal/truth` | the answer key of each kind of quest, computed from the ledger |
| `internal/referee` | reads the output with `read_committed` while the run goes on, notes when each result could first be seen, and compares it with the answer key |
| `internal/flink` | the REST API: submit, savepoint, checkpoint statistics |
| `internal/quest` | level definitions, runs, failures, SLOs, progress |
| `java/studio`, `java/testkit`, `java/sqlrunner` | events with Kafka sources and sinks, tests without a cluster, the runner for SQL scripts |

## 3. What differs from Kafka Quest

| Decision | Why |
|---|---|
| The unit is a **job**, not a process | submitting, recovering, and upgrading are what there is to learn |
| **One comparison** and an answer key per kind of quest, not grading code per level | every result in the course is a row with a key; a new quest usually needs one function of about 20 lines |
| Delay is measured when a **reader** sees a result, not by the record's timestamp | a transactional sink shows nothing before its commit, and timestamps would hide that |
| **One** Kafka broker | here Kafka is only input and output; the memory goes to TaskManagers |
| **Unit tests without a cluster** | feedback in seconds, also on a laptop that cannot run the lab. `quest check` grades them too: they catch what tonight's traffic happens not to show |
| The engine is a **copy**, not a shared module | the two courses run things differently; the price is fixing a common bug twice |

## 4. Technology (December 2026)

| Area | Choice | Notes |
|---|---|---|
| Flink | **2.2.2** on Java 21 | 2.4.0 is out, but 2.2 is the newest line that the Kafka, Iceberg, and Flink CDC connectors all support |
| Kafka connector | `flink-connector-kafka` 5.1.0-2.2 | inside each job's jar. `org.apache.flink.*` is loaded parent-first, so another copy in the cluster's `lib/` would win and clash |
| Kafka | 4.4.0, one KRaft node | |
| Checkpoint storage | RustFS 1.0 (S3) | |
| CDC and lakehouse | Flink CDC 3.7.0-2.2, Iceberg 1.12, Lakekeeper 0.15 | an image of its own, only for L11 |
| Operator | Flink Kubernetes Operator 1.16.1 | the Helm chart is rendered into `k8s/operator.yaml`, so learners need no Helm; without the webhook, which needs cert-manager |

## 5. Lessons from making it fair

| Problem | What happened | Fix |
|---|---|---|
| A crash of an idle machine | the job sat on one TaskManager, and killing the other did nothing: wrong jobs passed, right ones failed | kill the TaskManager that runs most of the job, and spread slots over machines |
| Wrong variants that fail for another reason | they failed, but not because of their mistake | `expect.txt` names the SLI to miss, and CI checks it |
| A JobManager that is born again | after a crash, its checkpoint statistics start from zero | `quest` samples them every second and adds up the lives |
| Two variants that look like one file | same size, checked out in the same second: Gradle played the variant before again, and CI judged the wrong code | copy variants by content and with new times |
| Luck | Flink takes the first checkpoint at a random moment within the interval, so a long interval sometimes passed L5-4 | grade the number of checkpoints too |
| A CPU share that is also a limit | with `cpu: 0.2` in a FlinkDeployment, the JobManager needed three minutes to start, and the next failure came before the job was back | give each pod a whole core |
| Restores that prove nothing | without high availability, a job began from nothing after a crash, later restored its own new checkpoint, and reached the number of restores that L12-4 asked for | an SLI for exactly that: `started_over` |
| A machine that survives running out of memory | after an `OutOfMemoryError` the TaskManager lived on with a broken storage client, and every checkpoint of the next run failed | `taskmanager.jvm-exit-on-oom` |
| Targets that nothing reaches | with no checkpoint at all, "uploads at most 200 MB" held | ask for completed checkpoints as well |
| A shortcut that the traffic allows | without `rebalance` and without `keyBy`, L1-2 counts right, because the topic is keyed by player | the unit tests are part of the grade |
| Bosses that were passed before they began | several boss fights only repeated their mission under more failures, and its solution passed unchanged | every boss asks for one thing more, and `expect.txt` plays the mission's solution against it |
| A topic that was deleted and still answered | right after a topic was created again, the broker once more described the old one. The referee read the results of the run before, and a right job failed | wait for the new topic's ID |
| A trap that depends on the moment | two copies of a job with the same transaction prefix disturb each other only if they restart in the right order | not used: a quest must fail a wrong job every time |
| Processing time in tests | when a test's input ends, windows by processing time do not fire | such a level (L13) has no unit test and is verified in the lab only |

## 6. Where it runs

- **Codespaces with 4 cores and 16 GB**, or a Linux machine of that size, with `make up`. k3d uses the host's network, which works on Linux only.
- **On a small laptop**, write the code and run its unit tests with `make test L=L5`. Grade in a Codespace.
- **CI** plays the levels in parallel jobs (`scripts/ci-shards.txt`).
