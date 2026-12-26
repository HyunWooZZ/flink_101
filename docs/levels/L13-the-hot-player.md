# L13 · The Hot Player

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 10, "Monitoring Flink Clusters and Applications" and "Tuning Checkpointing and Recovery", then Flink's [Monitoring back pressure](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/monitoring/back_pressure/) and [Checkpointing under backpressure](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/checkpointing_under_backpressure/)
> 🎯 Quests: L13-1 🟢 · L13-2 🔵 · L13-3 🗺️ · L13-4 💀 · L13-5 🧠
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

## The story

It is the night of the finals. Three famous players stream their matches, and their fans' bots log in and out on their accounts all evening. The ledger falls ten minutes behind. Somebody doubles the cluster. The ledger is still ten minutes behind, and three quarters of the machines are bored.

## Core ideas

### 1. Backpressure

A slow task cannot refuse work, but its input buffers fill up. Then the task before it cannot send, and waits; then the one before that, back to the source, which reads more slowly. Nothing is lost, and Kafka keeps what is not read yet. That is **backpressure**: a brake, and a signal.

| A task is | when it |
|---|---|
| busy | runs your code, or waits inside it |
| backpressured | has a result and nowhere to put it |
| idle | has nothing to do |

The bottleneck is the box that is busy while the boxes **before** it are backpressured.

### 2. Skew

`keyBy` spreads **keys** evenly, not records. A key with a thousand times the traffic of the others still goes to one task. More parallelism does not help: the hot key stays in one piece. In the web UI, one subtask has received far more records than its neighbors, and only that one is busy.

### 3. Do less before you do more

Before you add machines, ask whether every record must reach the slow step.

- **Aggregate first.** Add up a key's events over a short time, and pass on the sum. One cheap step in front of the expensive one.
- **Split the key.** For steps that are heavy even for sums: aggregate per `key + random(0..n)` in several tasks, then once more per key ("salting").
- **Aggregate before the shuffle.** Add up in every upstream task and send partial sums. Flink SQL does it for you with `table.optimizer.agg-phase-strategy` and mini-batches.

What you hold back must be state, or a crash loses it.

### 4. Barriers in a traffic jam

A checkpoint's barrier flows with the records (L5). When buffers are full, it waits in the queue like everything else, so checkpoints take longest when you need them most, and time out at some point. Two ways out:

- **Unaligned checkpoints**: the barrier jumps the queue, and the records it overtook are saved as part of the checkpoint. `execution.checkpointing.unaligned.enabled`, usually with `aligned-checkpoint-timeout`, so that it only happens under pressure.
- **Buffer debloating**: Flink keeps less data in flight when a task is slow. `taskmanager.network.memory.buffer-debloat.enabled`.

### 5. Work that any task can do

Some work needs all of a key's events in one place: adding them up, putting them in order. Other work needs only the event: parsing, checking a signature, making a hash. The second kind can be spread over all tasks with `rebalance()`, however famous a player is. Do it **before** `keyBy`, and let the results travel.

A map right behind the source is not spread. It is chained to the reader and gets what that reader's partitions hold, and a topic keyed by player is as skewed as its players. That is a second place to look when one subtask is busy and the others are not.

In L1, `rebalance` was the mistake: counting needs the key. The question is the same both times: what must this step see?

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L13-1 Find the slow box

Start `quest check L13-2` with the starter code, and look at the job in the web UI. Then see the skew in numbers:

```bash
JOB=$(curl -s localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid')
for v in $(curl -s localhost:30881/jobs/$JOB | jq -r '.vertices[].id'); do
  curl -s localhost:30881/jobs/$JOB/vertices/$v | jq -c '[.name, (.subtasks | map(.metrics["read-records"]))]'
done
```

### 🗺️ L13-3 Checkpoints under pressure

In `main`, set the interval to 3 seconds. For the second run add `env.getCheckpointConfig().enableUnalignedCheckpoints()`. Read quest's line `checkpoints:` and the **Checkpoints** tab, where each one shows its alignment duration and the data it persisted.

| | Completed | Slowest | Overtaken data |
|---|---|---|---|
| aligned | | | |
| unaligned | | | |

## What changed since the book

- Busy, backpressured, and idle time are metrics of every task. In 2019 the web UI sampled stack traces to guess.
- Unaligned checkpoints and buffer debloating are new.
- Flame graphs of a running box are built into the web UI (`rest.flamegraph.enabled`).

## Why this way? / Other options

**The busy box or the idle one after it?** The busy one. What comes after it is only waiting.

**When does salting fail?** When the step cannot be split: something that needs all events of a key in one place, in order. Then make the step cheaper, or treat the hot keys in a special way.

**Isn't backpressure good?** It keeps the job alive. It also makes every result late, delays checkpoints, and slows the healthy branches of the same job. Alert on lag in time, not on backpressure itself.

**Batch the writes instead?** Yes, if the store can take many rows in one call. Sinks built on `AsyncSinkBase` do that. It is the same idea at the other end.
