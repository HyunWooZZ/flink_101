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
| `mismatched_rows`, `freshness_seconds` | For tables: rows that differ from the source, and how long the table took to catch up |

## Two kinds of output

- **upsert**: the newest record of a key is its result. A dashboard reads like this. Writing a right result twice does no harm.
- **append**: every record is a result of its own. A list of receipts reads like this. Writing one twice is a duplicate.

## Points

A quest's hints share the points between its full score and a quarter of it; later hints cost more. Your best score counts. Checks are free: run them as often as you like.
