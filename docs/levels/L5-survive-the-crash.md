# L5 · Survive the Crash

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 3, "Checkpoints, Savepoints, and State Recovery", then Flink's [Fault tolerance via state snapshots](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/learn-flink/fault_tolerance/)
> 🎯 Quests: L5-1 🟢 · L5-2 🔵 · L5-3 🗺️ · L5-4 💀 · L5-5 🧠
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

## The story

Finance has started to read `studio.player_spend`: one row per player, with the number of purchases and the total. The job has run on one lucky machine for weeks. Machines die. Tonight one will, and finance must not notice.

## Core ideas

### 1. What a checkpoint is

A checkpoint is a consistent picture of the whole job at one point of the stream: how far each source has read, and what each operator remembers after exactly those records. Flink sends **barriers** through the stream with the records. When an operator has the barrier from all its inputs, it writes its state to durable storage, here RustFS (`s3://flink/checkpoints`).

After a crash, Flink starts the tasks again, gives them the state of the newest complete checkpoint, and moves the sources back to its offsets. Everything after it is read again. Because state and offsets go back **together**, every record counts exactly once in the state.

Checkpointing is off until a job asks for it, with `env.enableCheckpointing(...)` or the option `execution.checkpointing.interval`. A job without checkpoints is not restarted after a failure: it just fails.

### 2. State that Flink knows about

Flink can only save what it manages. A field of your function lives on the heap of one TaskManager and dies with it. **Keyed state** is handed out by Flink, belongs to the key of the current record, and is part of every checkpoint:

| State | Holds, per key |
|---|---|
| `ValueState<T>` | one value |
| `ListState<T>` | a list you append to |
| `MapState<K, V>` | a map whose entries are read and written one by one |
| `ReducingState`, `AggregatingState` | a running aggregate |

You describe the state once, in `open`, and then use it in `processElement`. There, `value()` is the value of the current key, or `null` the first time.

### 3. The interval is a trade

A short interval means little to read again after a crash, but more work for storage and, for transactional sinks (L6), more and smaller commits. A long one is cheap and makes every crash expensive. Two more options matter when checkpoints are slow: the minimum pause between them, and their timeout.

### 4. When the JobManager dies

The JobManager coordinates checkpoints and knows which one is the newest. With **high availability**, it writes the running jobs and that pointer to a store that outlives it (in the lab: ConfigMaps for the pointers, RustFS for the data). A new JobManager becomes the leader, finds the jobs there, and restores them. Open `k8s/flink.yaml` and find the options that start with `high-availability`.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L5-1 Watch a checkpoint

Turn checkpointing on in `PlayerSpend.java` (step a of L5-2 is one line), and run `quest check L5-2`. While it runs, open <http://localhost:30881>, click the job, then **Checkpoints**. Look at the history, open one checkpoint, and see how much each operator wrote.

Then look at the files themselves:

```bash
kubectl -n flink exec deploy/flink-jobmanager -- env | grep -i s3        # what the cluster was told
curl -s --aws-sigv4 aws:amz:us-east-1:s3 --user quest:questquest \
  'http://localhost:30900/flink?list-type=2&prefix=checkpoints/' | tr '>' '\n' | grep chk-
```

### 🗺️ L5-3 How often?

Change the interval, run `quest check L5-2` each time, and note the line that starts with `checkpoints:` and the slowest result.

| Interval | Checkpoints | Upload | Slowest result |
|---|---|---|---|
| 1 s | | | |
| 10 s | | | |
| 60 s | | | |

## Test without the lab

The job's logic runs on any machine with a JDK 21, without Kafka or Kubernetes:

```bash
./gradlew :levels:L5-survive-the-crash:job:test
```

## What changed since the book

- The book sets checkpoints up in Java code. Today every setting is also an option (`execution.checkpointing.*`) that you can give a job from outside.
- Flink 2.x restarts failed jobs with a growing delay (`exponential-delay`) when checkpointing is on. The book's fixed-delay strategy still exists.
- `RichFunction.open(Configuration)` is gone in 2.x; implement `open(OpenContext)`.
- **Unaligned checkpoints** let barriers overtake waiting records, so checkpoints finish under backpressure (L13).

## Why this way? / Other options

**What do readers see after a crash?** Records after the checkpoint are processed again, so an at-least-once sink writes some results twice. A result that replaces its older version, like a total per player, does not mind. A list of payments does; see L6.

**How can the stream keep flowing during a checkpoint?** Barriers cut the stream into "before" and "after" without stopping it. Each operator snapshots at its own moment, and the upload runs in the background. Only the short synchronous part blocks an operator.

**Checkpoint or savepoint?** The same mechanism with different owners. Checkpoints are Flink's: automatic, possibly incremental, deleted when newer ones exist. Savepoints are yours: taken on purpose, complete, kept until you delete them. You upgrade from savepoints (L7).

**Could the totals live in a database instead?** Then every purchase is a remote read and write, and after a crash you still have to work out which purchases the database has already seen. Local state with checkpoints keeps both in one place, which is why Flink works that way.
