# How grading works

Each level has an **SLA**: a promise Partition Studio made to another team. Each graded quest has **SLOs**: targets that keep the promise. An **SLI** is what quest measures.

`quest check` plays the game servers and writes down every event Kafka accepted, in a **ledger**. From the ledger it computes what a correct job writes, and compares your job's output topic with it, result by result. Nobody grades by feeling, and nobody reads your code.

## What can be measured

| SLI | Meaning |
|---|---|
| `completed` | All traffic was sent, and your job was still alive at the end. Part of every run |
| `missing_results` | Results a correct job writes and yours did not |
| `wrong_results` | Results with a wrong value, and records that are not JSON |
| `duplicate_results` | Extra copies, where every record counts (`mode: append`) |
| `unexpected_results` | Results nobody asked for |
| `missing_columns` | Columns the readers need and the results lack |
| `result_delay_seconds` | The slowest result: from the moment everything it depends on had reached Kafka, to the moment a reader of committed data could see it right |
| `restored_from_checkpoint` | How often the job continued from a checkpoint or savepoint |
| `started_over` | How often a crash or a release made the job begin from nothing, although it had state |
| `completed_checkpoints`, `failed_checkpoints` | Counted by the JobManager |
| `state_mb` | The size of the job's state in the last checkpoint |
| `checkpoint_mb` | What a typical checkpoint uploaded (the median of the last five). Incremental checkpoints upload less than the state |
| `checkpoint_seconds` | The slowest checkpoint |
| `restarts` | How often the job restarted |
| `failed_tests` | Unit tests of your job that fail. Part of every run of a job that has some |
| `passed_tests` | Unit tests that pass, where writing them is part of the quest |
| `finished` | Whether a job that should end did, by itself |
| `wrong_dead_letters` | Records that are not events and are missing in the dead-letter topic, and records that do not belong there. Compared byte for byte |
| `metric_peak` | The highest value that quest saw of a metric that your job reports itself |
| `mismatched_rows`, `freshness_seconds` | For tables: rows that differ from the source, and how long the table took to catch up |

## Two kinds of output

- **upsert**: the newest record of a key is its result. A dashboard reads like this. Writing a right result twice does no harm.
- **append**: every record is a result of its own. A list of receipts reads like this. Writing one twice is a duplicate.

## Points

A quest's hints share the points between its full score and a quarter of it; later hints cost more. Your best score counts. Checks are free: run them as often as you like.

`quest status` shows two sums. **Measured** are missions and boss fights: a run decided. **Written** are tutorials, explorations, and quizzes: quest checks that you wrote something, and for explorations that you played the runs they compare, but nobody can tell from here whether it is right. Each of them has a review that appears when you are done. Compare it with what you wrote; that is where these quests teach something.
