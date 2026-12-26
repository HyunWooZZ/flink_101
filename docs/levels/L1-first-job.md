# L1 · First Job

> 📖 Read first: *Stream Processing with Apache Flink*, chapters 1 to 3 and 5, then Flink's [DataStream API overview](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/overview/)<br>
> 🎯 Quests: [L1-1](../quests/L1-1.md) 🟢 · [L1-2](../quests/L1-2.md) 🔵 · [L1-3](../quests/L1-3.md) 🗺️ · [L1-4](../quests/L1-4.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Welcome to Partition Studio. The game servers write every login, match, and purchase to the Kafka topic `game.events`, and you own the jobs that read it. The first one is small: count how many events each player sent. The community team rewards active players by it. This week, some very active players got nothing.

## Core ideas

### 1. From code to tasks

A Flink program describes a **graph**: a source, some operators, a sink. `env.execute()` sends the graph to the JobManager, which cuts it into **tasks** and gives them to TaskManagers. Each operator runs in as many copies as its **parallelism**. Every copy has its own instance of your function, on its own thread, maybe on another machine.

```
source ──▶ count ──▶ sink          the graph you wrote

source[0] ─┬─▶ count[0] ──▶ sink[0]
           ╳                       what runs with parallelism 2
source[1] ─┴─▶ count[1] ──▶ sink[1]
```

### 2. keyBy decides who counts

A task only knows the records it received. To count per player, all records of a player must reach the same task. `keyBy(e -> e.playerId)` guarantees that: it hashes the key and sends equal keys to the same task. After it, functions can also use **keyed state**, which Flink keeps for each key.

![Two counting tasks. When records go to any task, each has a part of the player Fox; after keyBy, one task has all three of Fox's records.](../figures/l1-keyby.svg)

1. This task has seen Fox twice, and says 2.
2. The other one has seen Fox once, and says 1. Nobody says 3.
3. After `keyBy`, all of Fox's records come to the same task.
4. Owl's records go to another one. Each player is counted in one place.

### 3. Ways to send a record on

| | Goes to | Use it for |
|---|---|---|
| forward (the default between operators of the same parallelism) | the task with the same number | chaining, no network |
| `keyBy` | the task that owns the key | anything per key |
| `rebalance` (the default when the parallelism changes) | the next task in turn | even load, when any task can do the work |
| `broadcast` | every task | rules and settings (L8) |

### 4. Slots, parallelism, and chains

A TaskManager offers **slots**. The lab's have two each, and a run gets two TaskManagers unless a quest says otherwise. One slot holds one parallel slice of the whole job, so a job needs as many slots as its highest parallelism.

Operators that only forward records are **chained**: they run in one thread and hand records over with a method call. The UI draws a chain as one box. Chaining saves threads, buffers, and serialization, and it hides which part of the chain is slow.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L1-1 Read the job graph

Start `quest check L1-2` in one terminal; it will not pass yet. While it runs, open <http://localhost:30881> and click the job. Then look at the same graph through the REST API:

```bash
curl -s localhost:30881/jobs/overview | jq '.jobs[] | {jid, name, state}'
curl -s localhost:30881/jobs/<jid> | jq '.vertices[] | {name, parallelism, tasks}'
```

And at what the job writes:

```bash
kubectl -n flink exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic studio.player_events --from-beginning --max-messages 10
```

### 🗺️ L1-3 More tasks, fewer boxes

In `main`, try `env.setParallelism(1)` and `env.setParallelism(4)`, then `env.disableOperatorChaining()`. Run `quest check L1-2` for each.

| | Boxes | Tasks | Slots in use |
|---|---|---|---|
| parallelism 1 | | | |
| parallelism 2 | | | |
| parallelism 4 | | | |
| 2, no chaining | | | |

## Test without the lab

```bash
./gradlew :levels:L1-first-job:job:test
```

`MiniJob` runs your `build` method on a small Flink inside the test. It fails with the starter code for the same reason the quest does. `quest check` runs a job's unit tests too, and they must pass: tonight's traffic cannot show everything that a job does wrong.

## What changed since the book

- The book's examples are in **Scala**. Flink 2.0 removed the Scala APIs; use Java, as here.
- `FlinkKafkaConsumer` and `FlinkKafkaProducer` are gone. `KafkaSource` and `KafkaSink` replace them, attached with `fromSource` and `sinkTo`.
- The DataSet API for batch is gone too. The DataStream API and SQL run both batch and streaming.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**The topic is keyed by player already. Why keyBy again?** Because it only happens to work without. Take the starter's `rebalance` out and add nothing: the numbers in the lab are right, and the unit test, whose events come in no such order, still fails. A step that spreads records out, a source that reads two topics, or a new key in the topic breaks it silently. `keyBy` says what the count needs. If you know that the partitioning is right and want to save the shuffle, `DataStreamUtils.reinterpretAsKeyedStream` exists, with the risk being yours.

**What if the source has more tasks than the topic has partitions?** A partition is read by exactly one source task, so the extra ones have nothing to do. Give the source at most as many tasks as partitions; the operators after `keyBy` can have more.

**Task, slot, TaskManager?** The TaskManager is a process with memory. A slot is a fixed share of it. Tasks of different boxes share a slot, so one slot runs a full slice of the job.

**Why not just count in a database?** An `UPDATE ... SET n = n + 1` per event works until the first retry counts an event twice. L5 and L6 are about that.
