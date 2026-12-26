# L14 · Too Big for Memory

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 7, "Performance and Robustness of Stateful Applications", then Flink's [State backends](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/state_backends/) and [Large state tuning](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/state/large_state_tuning/)<br>
> 🎯 Quests: [L14-1](../quests/L14-1.md) 🟢 · [L14-2](../quests/L14-2.md) 🔵 · [L14-3](../quests/L14-3.md) 🗺️ · [L14-4](../quests/L14-4.md) 💀 · [L14-5](../quests/L14-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Matchmaking wants everything the studio knows about a player next to the stream: 112 kilobytes of match history each. On the test system with fifty players the job was perfect. Tonight ten thousand come, and it dies after half a minute, comes back, and dies again. The code is right. It is the place where the state lives that is too small.

In this level you change only `flink.yaml`: options that quest passes along with the job. The mission is about where the state lives, the boss fight about how it gets out of the machine and back.

## Core ideas

### 1. A TaskManager's memory

`taskmanager.memory.process.size` is all a TaskManager may use, and Flink divides it up. For the lab's 1,536 MB, roughly:

| | MB | For |
|---|---|---|
| task heap | 300 | your objects, and state with the HashMap backend |
| managed memory | 435 | RocksDB's caches and buffers, sorting in batch jobs |
| network | 110 | buffers between tasks |
| framework, metaspace, overhead | 700 | Flink itself, classes, threads, native memory |

### 2. State backends

| | Keeps state | Access | Limit | Checkpoints |
|---|---|---|---|---|
| `hashmap` | as objects on the heap | fastest | the heap | always complete |
| `rocksdb` | serialized, on local disk, hot parts in managed memory | slower | the disk | complete or incremental |
| `forst` | like RocksDB, in object storage, with local disk as a cache | slowest, can be asynchronous | object storage | almost free: the files are there already |

The choice is configuration. The job's code is the same, and a canonical savepoint can move the state from one to another.

### 3. Incremental checkpoints

RocksDB writes sorted files and never changes them; it only merges old ones into new ones from time to time. So a checkpoint can be a list of files, and only files that the bucket does not have yet need to be uploaded. That is `execution.checkpointing.incremental`. The state is 1.1 GB, and a checkpoint uploads a few dozen megabytes. When RocksDB merges, one is bigger for a moment: in the lab, between 3 and 270 MB.

![What a checkpoint uploads. A complete one uploads four files, an incremental one only the new file, and after a merge one big file.](../figures/l14-incremental.svg)

1. A complete checkpoint uploads all of the state, every time.
2. An incremental one names the files that are in the bucket already, and uploads only the new one.
3. RocksDB has merged old files into a new one, which the bucket does not have yet.

### 4. State that lives elsewhere

With ForSt, the state's home is object storage, and the machine's disk is only a cache. A job can start before its state is "there", checkpoints cost almost nothing, and the disk no longer limits the size. The price is latency for everything that is not in the cache, and Flink 2.x hides much of it with asynchronous state access, which SQL jobs use already.

### 5. Coming back with a lot of state

An outage has parts, and only some grow with the state:

![A timeline of two outages. Noticing the crash and getting a new machine take the same time; downloading the state takes much longer with a lot of state.](../figures/l14-recovery.svg)

1. Flink has to notice the crash. That takes seconds, whatever the state is.
2. A new TaskManager takes seconds, too.
3. The state is downloaded. This part grows with its size.
4. The job reads again what came since the checkpoint. This part grows with the interval, and with everything before it.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L14-1 Where the memory goes

In the web UI, open **Task Managers**, click one, and look at **Metrics**. Or:

```bash
TM=$(curl -s localhost:30881/taskmanagers | jq -r '.taskmanagers[0].id')
curl -s localhost:30881/taskmanagers/$TM | jq '.memoryConfiguration | map_values(. / 1048576 | floor)'
```

### 🗺️ L14-3 Three backends

For ForSt, set `state.backend.type: forst`. For HashMap, lower `HISTORY_BYTES` to 16 KB, or it will not survive.

| | State | Typical upload | Slowest result |
|---|---|---|---|
| hashmap, 16 KB | | | |
| rocksdb, complete | | | |
| rocksdb, incremental | | | |
| forst | | | |

## What changed since the book

- `MemoryStateBackend` and `FsStateBackend` are gone. Where the state lives (`state.backend.type`) and where checkpoints go (`execution.checkpointing.dir`) are now two separate options.
- RocksDB uses managed memory by default, so it no longer grows without limit.
- ForSt and **disaggregated state** are new in 2.0.
- Changelog-based checkpoints and file merging make checkpoints of big states faster and their files fewer.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Why RocksDB, if it is slower?** Because the state fits, garbage collection does not suffer from it, and checkpoints are incremental. Use HashMap for small state that must be very fast.

**Who deletes the old files?** Flink keeps count of which checkpoints refer to which file. A lifecycle rule in the bucket that deletes "files older than a week" destroys the newest checkpoint, because its oldest files are the ones that never changed.

**Why does the lab kill a TaskManager that runs out of heap?** A JVM can survive an `OutOfMemoryError`, but what was running at that moment may not: here, the client for object storage stayed broken, and every later checkpoint failed. `taskmanager.jvm-exit-on-oom: true` (in `k8s/flink.yaml`) ends the process, and Kubernetes starts a clean one.

**OOMKilled without an exception?** Then native memory went over the container's limit. Give `taskmanager.memory.jvm-overhead` more room, and look at what else allocates outside the heap.

**Or keep less?** Always the first question. A TTL, a smaller history, or a reference to an object in storage instead of the object itself.
