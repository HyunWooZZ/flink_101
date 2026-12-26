# L2 · The Quiet Region

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 2, "Time Semantics", and chapter 6, then Flink's [Generating watermarks](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/event-time/generating_watermarks/)<br>
> 🎯 Quests: [L2-1](../quests/L2-1.md) 🟢 · [L2-2](../quests/L2-2.md) 🔵 · [L2-3](../quests/L2-3.md) 🗺️ · [L2-4](../quests/L2-4.md) 💀 · [L2-5](../quests/L2-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Live ops watches a dashboard during in-game events: how many logins, matches, and purchases in every ten seconds. The numbers look plausible and are wrong, because some game servers hold events back for a few seconds. And next week the Nordic region goes down for maintenance in the middle of the evening.

## Core ideas

### 1. Two clocks

**Processing time** is the clock of the machine that runs your task. **Event time** is when something happened, and it travels inside the record (`event_time`). A window by processing time counts what arrived in ten seconds. A window by event time counts what happened in them, and gives the same answer when you run the job again tomorrow.

### 2. The watermark

With event time, somebody has to decide when a window is complete. That is the **watermark**: a time that flows through the job with the records and says "I do not expect anything older than this". A window closes when the watermark passes its end.

`forBoundedOutOfOrderness(4 s)` sets the watermark four seconds behind the newest event so far. For a window from 0 to 10:

| Arrives | Newest | Watermark | What happens |
|---|---|---|---|
| event 9 | 9 | 5 | counted |
| event 12 | 12 | 8 | belongs to the next window |
| event 8 | 12 | 8 | late, but the window is open: counted |
| event 14 | 14 | 10 | the window closes and emits its count |
| event 7 | 14 | 10 | its window is gone: dropped |

A bigger bound loses less and makes every result later. That is the trade of event time.

![A timeline of five events. The watermark follows the newest event at a distance of four seconds, and the window closes when it reaches 10.](../figures/l2-watermark.svg)

1. Event 12 is the newest. The watermark rises to 8.
2. Event 8 comes after event 12. Its window is still open, so it counts.
3. Event 14 moves the watermark to 10. The window closes and emits its count.
4. Event 7 belongs to a window that is gone. It is dropped.

### 3. Windows

`keyBy(...).window(...)` groups the records of a key. **Tumbling** windows follow each other, **sliding** ones overlap, and **session** windows end after a pause (L3). An `AggregateFunction` keeps one running value per window instead of all its records; a `ProcessWindowFunction` behind it adds the window's bounds and the key.

### 4. The slowest partition sets the time

Every partition of the topic has its own watermark. A task that reads several of them, or receives from several tasks, takes the **smallest**: only then is it true for all of them.

![A timeline of three partitions and the watermark of the task that reads them. When partition 2 goes silent, the task's watermark stands still until the partition is marked as idle.](../figures/l2-idle.svg)

1. Partition 2 has no more events. Its watermark stays at 20:00:12.
2. The task takes the smallest of the three, so its watermark stays there, too, and no window closes.
3. With `withIdleness`, the partition is left out after it has been silent for long enough.
4. The other two decide, and the watermark rises again.

A partition with no events never moves its watermark. `withIdleness(duration)` tells Flink to leave a partition out of the minimum after it has been silent for that long, until its next event.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L2-1 Watch the watermark

Do step a of L2-2 first, with any bound, and start `quest check L2-2`. In the web UI, click the job, then the box that counts, then **Watermarks**. Or ask the REST API:

```bash
JOB=$(curl -s localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid')
for v in $(curl -s localhost:30881/jobs/$JOB | jq -r '.vertices[].id'); do
  curl -s localhost:30881/jobs/$JOB/vertices/$v/watermarks | jq -c 'map(.value | tonumber / 1000 | floor | todate)'
done; date -u
```

### 🗺️ L2-3 How long to wait?

| Bound | Wrong windows | Slowest result |
|---|---|---|
| 0 s | | |
| 1 s | | |
| 4 s | | |
| 12 s | | |

## Test without the lab

```bash
./gradlew :levels:L2-the-quiet-region:job:test
```

## What changed since the book

- Timestamps and watermarks were assigned with `assignTimestampsAndWatermarks` and periodic or punctuated assigners. Today one `WatermarkStrategy` does it, best given to `fromSource`, where it works **per partition**.
- `withIdleness` did not exist. The book's advice for idle sources was to write your own.
- `Time.seconds(10)` is gone in 2.x; windows take a `java.time.Duration`.
- **Watermark alignment** (`withWatermarkAlignment`) pauses partitions that run far ahead of the others, which helps when a job reads a backlog.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**A clock in the future?** One event dated six hours ahead moves its partition's watermark six hours ahead, and honest events become late. Filter impossible timestamps before they reach the watermark.

**What about events that come after the window closed?** Dropping is the default, and it is silent. You can keep windows a while longer and send corrections (`allowedLateness`), or catch the stragglers in a side output. Both are in L3.

**When is processing time right?** When the question is about the job itself, or when an early answer matters more than a repeatable one. It needs no watermark and never waits.

**Why not count per event and let the dashboard add up?** That works, and moves the problem: now the dashboard must decide when a window is complete.
