# Level map

> How levels are built and graded: [Design](design.md) and [How grading works](slo.md). 한국어: [레벨 맵](ko/curriculum.md)
> Each level: read the 📖 book chapter (*Stream Processing with Apache Flink*, Hueske and Kalavri, 2019) and Flink's documentation, then prove it in quests. Every guide ends with what changed since the book.

Quests: 🟢 tutorial · 🔵 mission · 💀 boss fight · 🗺️ exploration · 🧠 quiz

## Act 1. Time

| Level | 📖 | You learn | Mission: what is wrong with the job | 💀 Boss fight |
|---|---|---|---|---|
| [L1 First Job](levels/L1-first-job.md) | 1–3, 5 | job graph, tasks, slots, `keyBy` | spreads a player's events over all tasks and counts too few | (none) |
| [L2 The Quiet Region](levels/L2-the-quiet-region.md) | 2, 6 | event time, watermarks, idleness | counts events in the window they arrived in | a partition goes quiet, and time stops |
| [L3 Sessions and Stragglers](levels/L3-sessions-and-stragglers.md) | 6 | session windows, allowed lateness, side outputs | cuts play sessions into 15-second pieces | events arrive 30 seconds late, the dashboard has 10 |

## Act 2. State

| Level | 📖 | You learn | Mission: what is wrong with the job | 💀 Boss fight |
|---|---|---|---|---|
| [L4 Twice and Never](levels/L4-twice-and-never.md) | 6, 7 | keyed state, timers, state TTL | passes duplicates on; the obvious fix remembers forever | report matches that never end, with events out of order and a crash |
| [L5 Survive the Crash](levels/L5-survive-the-crash.md) | 3, 7 | checkpoints, recovery, JobManager high availability | has no checkpoints, and keeps its totals in a field | two TaskManager crashes and a JobManager crash |
| [L6 One Receipt](levels/L6-one-receipt.md) | 3, 8 | two-phase commit, Kafka transactions, their timeout | writes some receipts twice after a crash | three crashes on sale night, and purchases that are sent twice |
| [L7 Ship It](levels/L7-ship-it.md) | 7, 10 | savepoints, operator IDs, state that changes shape, batch mode for a backfill | version 2 cannot read version 1's state, once loudly and once silently · a correction of the past counts copies and never ends | a release between two crashes |

## Act 3. Bringing data together

| Level | 📖 | You learn | Mission: what is wrong with the job | 💀 Boss fight |
|---|---|---|---|---|
| [L8 Two Streams](levels/L8-two-streams.md) | 5–7 | window and interval joins, broadcast state, two keyed streams with `MapState` and `ListState` | joins in windows and loses long matches · loses the purchases of players it does not know yet | rules change while the job runs, each with a time from which it holds |
| [L9 Ask Outside](levels/L9-ask-outside.md) | 8 | async I/O, capacity, retries | asks a service one record at a time | the service becomes slow and fails |
| [L10 In SQL](levels/L10-in-sql.md) | docs | dynamic tables, window top N, temporal joins | gives everybody first place | the tier a player had at that moment, from a table that is silent |
| [L11 Follow the Table](levels/L11-follow-the-table.md) | docs | Flink CDC, Iceberg upserts, several tables from one job | reads every change and never commits | a second table of totals, and a crash in the middle of the first copy |

## Act 4. Running it

| Level | 📖 | You learn | Mission: what is wrong with the job | 💀 Boss fight |
|---|---|---|---|---|
| [L12 The Operator](levels/L12-the-operator.md) | 9, 10 | application clusters, upgrade modes, high availability | every release starts from nothing | the JobManager dies, then a release |
| [L13 The Hot Player](levels/L13-the-hot-player.md) | 10 | backpressure, skew, pre-aggregation, unaligned checkpoints | one write per event, and three players send most of them | a costly column for every event, nine in ten from three players, and a crash |
| [L14 Too Big for Memory](levels/L14-too-big-for-memory.md) | 7, 10 | memory model, RocksDB and ForSt, incremental checkpoints | keeps 1.1 GB of state on two heaps of about 300 MB | back within a minute with all of it, and checkpoints that upload only what is new |
| [L15 Three Times the Traffic](levels/L15-three-times-the-traffic.md) | 3, 10 | parallelism, key groups, the adaptive scheduler, partition discovery | nailed to two tasks | machines and partitions are added while the job runs |

## Final raid

| Level | What happens |
|---|---|
| [L16 The Raid](levels/L16-the-raid.md) | First you write a whole job from an empty directory: source, clock, state, dead letters, a metric, sinks, and tests. Then the jobs you wrote in L6, L9, and L13 play season launch, with everything breaking at once and one demand that is new to each. Last, you write down the architecture, a decision, and a postmortem |

## What the lab starts

| Always | Only for |
|---|---|
| Kafka (one broker), RustFS (checkpoints), Flink (one JobManager, 1–4 TaskManagers) | L11: PostgreSQL, Lakekeeper, a Flink image with CDC and Iceberg · L12: the Flink Kubernetes Operator · L15: the adaptive scheduler |
