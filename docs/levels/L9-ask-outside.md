# L9 · Ask Outside

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 8, "Asynchronously Accessing External Systems", then Flink's [Async I/O](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/operators/asyncio/)<br>
> 🎯 Quests: [L9-1](../quests/L9-1.md) 🟢 · [L9-2](../quests/L9-2.md) 🔵 · [L9-3](../quests/L9-3.md) 🗺️ · [L9-4](../quests/L9-4.md) 💀 · [L9-5](../quests/L9-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The rewards team wants the player's tier in every finished match. The tier lives in the profile service, which belongs to another team, answers in 50 milliseconds, and is reliable, mostly. The job that asks it was finished in ten minutes and is now four minutes behind.

For this level, quest runs the profile service itself, on your machine. It counts how many requests it gets, and how many at once.

## Core ideas

### 1. Waiting is the bottleneck

A task handles one record at a time. If each one waits 50 ms for an answer, the task does 20 records per second, with an idle CPU. **Little's law** says how many requests must be on their way at once to keep up:

```
requests in flight = rate × latency        160/s × 0.05 s = 8
```

In the web UI, the asking box is 100% busy (waiting inside your function counts as busy), and the boxes before it are **backpressured**: their output buffers are full, so they stop too, back to the source.

![One task that waits for each answer handles three records in the time in which async I/O with three requests on their way handles more than six.](../figures/l9-in-flight.svg)

1. One record at a time: the task waits for each answer before it asks again.
2. Three requests are on their way at once.
3. As soon as one answer is there, the next request goes out.

### 2. Async I/O

`AsyncDataStream` puts an operator around an `AsyncFunction`. `asyncInvoke` starts a request and returns at once; a callback completes the `ResultFuture` later. Two numbers bound it:

- **capacity**: how many records may be on their way per task. When it is reached, the operator stops taking records, and backpressure does the rest.
- **timeout**: how long one record may take, all retries included. After it, `timeout()` is called, which fails the job unless you override it.

The client must be asynchronous itself. A blocking call inside `asyncInvoke` blocks the task just like before.

### 3. Order and time

`unorderedWait` emits answers as they come; `orderedWait` keeps the order of the records, so one slow answer holds back the ones behind it. In event time, unordered still never lets a record overtake a watermark.

![A timeline of three answers, of which the first request's is slow. orderedWait holds the others back until it is there; unorderedWait emits them as they come.](../figures/l9-order.svg)

1. The answer to request 2 is there first.
2. Then the one to request 3.
3. The answer to request 1 is slow. In order, the other two have to wait for it. Unordered, they left long ago, but no record overtakes a watermark.

### 4. When the service fails

An exception fails the task, and the job restarts from its checkpoint, asking the sick service everything since then once more. Failure is normal for a remote service, so handle it where it happens:

1. **Retry**, with a growing pause, a limited number of times.
2. **Wait.** Retries fill the capacity, the source slows down, and Kafka keeps the events. For most jobs that is right.
3. **Give up on one record**: send it to a side output or write it without the tier. Only if someone downstream can live with that.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L9-1 Do the arithmetic

Start `quest check L9-2` with the starter code, and look at the colors of the boxes in the web UI: red is busy, dark is backpressured. Then read the numbers:

```bash
JOB=$(curl -s localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid')
for v in $(curl -s localhost:30881/jobs/$JOB | jq -r '.vertices[].id'); do
  curl -s localhost:30881/jobs/$JOB/vertices/$v/backpressure | jq -c '[.subtasks[] | {busy: .busyRatio, backpressured: .ratio, idle: .idleRatio}]'
done
```

The first answer is often empty: asking starts the measurement.

### 🗺️ L9-3 How many at once?

quest prints `profile service: ... at most N at once` after each run.

| Capacity | Slowest result | Most at once |
|---|---|---|
| 1 | | |
| 10 | | |
| 100 | | |
| 1,000 | | |

## Test without the lab

```bash
make test L=L9
```

The tests start a small service of their own.

## What changed since the book

- Retries are built in: `unorderedWaitWithRetry` and `orderedWaitWithRetry`, with fixed or exponential delays.
- SQL has the same: lookup joins with `'lookup.async'` and retry hints, and asynchronous scalar functions.
- Java's own `HttpClient` is asynchronous. The book needed a library.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Why not parallelism 50?** Each parallel instance costs a thread, network buffers, and a share of a slot, only to wait. Use parallelism for work and asynchrony for waiting.

**What does a checkpoint do with requests on their way?** The operator saves the records that have no answer yet. After a crash it asks again, so the service can get the same question twice. For lookups that is harmless.

**A cache?** Often the best first step: the same players finish many matches. Decide how old an answer may be, and give the cache a size. In this lab the players are too many for it to help much, on purpose.

**Bring the data into the job.** If the profiles come as a stream of changes, keep them in keyed state and never ask anybody. No latency, no load on the service, and a replay gives the answer of that time, not of today. L10 does it.
