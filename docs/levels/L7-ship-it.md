# L7 · Ship It

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 7, "Evolving Stateful Applications", and chapter 10, "Managing Savepoints", then Flink's [Savepoints](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/savepoints/)<br>
> 🎯 Quests: [L7-1](../quests/L7-1.md) 🟢 · [L7-2](../quests/L7-2.md) 🔵 · [L7-3](../quests/L7-3.md) 🗺️ · [L7-4](../quests/L7-4.md) 💀 · [L7-5](../quests/L7-5.md) 🧠 · [L7-6](../quests/L7-6.md) 🔵<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The community team wants one more column: when was this player last seen? It is a change of ten lines. The job has run for four months, and its state holds four months of counts. A web service you would just restart. A job with state has to hand over its memory.

## Core ideas

### 1. Savepoints

A savepoint is a checkpoint that you take on purpose. `stop` with a savepoint takes one, lets the sinks commit, and ends the job; nothing is processed after it. A new job, or a new version, starts from its path and goes on with the same state and the same offsets.

![Two upgrades. A job that is just replaced starts with an empty state; one that is stopped with a savepoint goes on with the same state and offsets.](../figures/l7-savepoint.svg)

1. Version 1 is killed and version 2 started. It knows nothing of what version 1 had counted.
2. Version 1 is told to stop with a savepoint. It processes nothing after it.
3. The savepoint holds the state and the offsets, for example at `s3://flink/savepoints/savepoint-1a2b...`.
4. Version 2 starts from that path and goes on where version 1 has stopped.

### 2. Who is who: operator IDs

A savepoint is a map from **operator IDs** to state. When a job starts from it, each operator looks up its own ID. You choose the ID with `.uid("...")`. Without it, Flink computes one from the shape of the graph, and any change of the graph can change it.

![A savepoint and a new version in two cases. An ID that Flink computed is another one after a change of the graph; an ID you chose is the same.](../figures/l7-uid.svg)

1. Without a `uid`, Flink computes an ID from the shape of the graph.
2. The new version has one more operator, and the computed ID is another one. The state in the savepoint belongs to nobody.
3. With `.uid("totals")`, the savepoint has the state under that name.
4. The new version asks for the same name and finds its state.

If there is state for an ID that the new job does not have, Flink refuses to start. That is a feature: the alternative is losing it without a word.

**Give every operator with state a `uid` on the first day**, sources and sinks included: a source keeps offsets, and a sink may keep transactions.

### 3. State that changes shape

For POJOs and Avro records, Flink stores the fields by **name**, and can read old state with a new class:

| Change to a POJO | Old state |
|---|---|
| add a field | the new field gets Java's default (0, null) |
| remove a field | its value is dropped |
| rename a field | both of the above: the value is gone |
| change a field's type | not possible |
| rename the class | not possible |

A class that is not a POJO falls back to Kryo, which can do none of this. `pipeline.generic-types: false` makes the job fail instead of falling back.

### 4. Changes that a savepoint does not survive

Another **key** type, another state type under the same name, or a smaller maximum parallelism than before. Then you need a way around: process the topic again from the start, or rewrite the savepoint with the State Processor API.

Flink compares IDs, names, and types, and nothing else. It cannot know what a value means. So "it started" says little: compare the results.

### 5. A job that ends

The same job can work through a topic's past. Two settings make it a **backfill**:

- **A bounded source.** `setBounded(...)` on the source's builder names the offsets at which each partition ends. Without it, a Kafka source waits for more, forever. `Studio.eventsBuilder(args)` is `Studio.events(args)` before its `build()`.
- **Batch mode.** `env.setRuntimeMode(RuntimeExecutionMode.BATCH)` tells Flink that the input ends. It then sorts by key and works through one key after the other.

| | Streaming | Batch |
|---|---|---|
| A keyed `reduce` emits | the new value after every record | the final value, once per key |
| Keyed state | lives until somebody clears it | lives while its key is worked on |
| After a failure | back to the newest checkpoint | the failed step runs again; there are no checkpoints |
| Watermarks | rise with the events | jump to the end when all events are read |

Write the corrected rows to a new topic or table, compare, and only then let the readers switch.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L7-1 Stop, and go on

Start version 1 by hand, and send it some events:

```bash
./gradlew :levels:L7-ship-it:v1:jar
kubectl -n flink exec -i deploy/flink-jobmanager -- sh -c 'cat > /tmp/v1.jar' < levels/L7-ship-it/v1/build/libs/v1.jar
kubectl -n flink exec deploy/flink-jobmanager -- bin/flink run -d /tmp/v1.jar \
  --brokers kafka:9092 --input game.events --output studio.player_totals
bin/loggen -brokers localhost:30092 -topic game.events -limit 20000 -dials '{"rate":500,"schema_version":1}'
```

In another terminal, while it runs:

```bash
kubectl -n flink exec deploy/flink-jobmanager -- bin/flink stop <job id>       # prints the savepoint's path
kubectl -n flink exec deploy/flink-jobmanager -- bin/flink run -d -s <path> /tmp/v1.jar \
  --brokers kafka:9092 --input game.events --output studio.player_totals
```

Clean up when you are done: a job runs until you cancel it, and a savepoint stays until you delete it.

```bash
kubectl -n flink exec deploy/flink-jobmanager -- bin/flink cancel <job id>
kubectl -n flink exec deploy/flink-jobmanager -- bin/flink savepoint -d <path>
```

The topics exist after the first `quest check L7-2`.

### 🗺️ L7-3 What can change?

| Change to version 2 | Starts from the savepoint? | What it said |
|---|---|---|
| a new operator without state | | |
| `keyBy(e -> e.serverId)` | | |
| a field removed from `Totals` | | |
| `env.setParallelism(4)` | | |

Look at quest's `wrong` as well as at the start: which of these changes started and was not right?

## Test without the lab

```bash
make test L=L7
```

The tests cannot see the release itself: they know only version 2. That is the point of this level. The backfill's test runs your `build` method in batch mode.

## What changed since the book

- `cancel -s` is deprecated; `stop` ends a job properly, with a last savepoint.
- Savepoints can be taken in the state backend's **native** format, which is faster, or in the canonical one, which allows changing the backend.
- When a job starts from a savepoint, it can **claim** it: Flink then owns it and may delete it later. The default leaves it alone.
- POJO and Avro state can evolve. The book still had to say that only Avro could.
- The Kubernetes operator (L12) does stop, savepoint, and restore for you.
- The DataSet API was the book's way to process a bounded input. It is gone: the DataStream API runs in both modes.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**No uid in production?** Read the generated IDs from the savepoint or the logs and pin them with `setUidHash`. Then add proper ones with the next release.

**Why not just process everything again?** Sometimes that is the best release: a new job reads the topic from the start into a new output, and the readers switch when it has caught up (blue/green). It needs a topic that still has everything, twice the resources for a while, and readers that can switch. If you only need the corrected past and not a job that goes on, it is the backfill of L7-6.

**What does `allowNonRestoredState` do?** It starts the job although some of the savepoint's state has no owner. Use it when you removed an operator on purpose, and never to make an error go away.

**Why are Kryo and Java serialization a problem?** Their bytes belong to one version of one class. Adding a field can make them unreadable, and you find out on release night.
