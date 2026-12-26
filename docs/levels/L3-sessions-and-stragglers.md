# L3 · Sessions and Stragglers

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 6, "Window Operators" and "Handling Late Data", then Flink's [Windows](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/operators/windows/)<br>
> 🎯 Quests: [L3-1](../quests/L3-1.md) 🟢 · [L3-2](../quests/L3-2.md) 🔵 · [L3-3](../quests/L3-3.md) 🗺️ · [L3-4](../quests/L3-4.md) 💀 · [L3-5](../quests/L3-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Game design asks a simple question: how long do people play? The first answer, "most sessions last 15 seconds", came from a job that cut the evening into 15-second pieces. At the same time live ops learns that phones on trains send their events half a minute late, and that the dashboard never hears about them.

## Core ideas

### 1. Windows that follow the player

Tumbling and sliding windows are laid over time, the same for everybody. A **session window** belongs to one key and ends after a pause. For one player with events at these seconds, and a gap of 15:

![A timeline of one player's events at seconds 0, 5, 12, 40, 47, and 70, and the three sessions they make. A late event at second 30 makes the second session longer.](../figures/l3-sessions.svg)

1. The events at 0, 5, and 12 are one session. It ends 15 seconds after the last one, at 27.
2. The event at 40 opens a new session, and 47 makes it longer. The event at 70 opens a third.
3. An event of second 30 arrives late.
4. Its window goes from 30 to 45 and touches the session that begins at 40. The two become one, from 30 to 62.

Flink builds sessions by merging: each event opens a window from its time to its time plus the gap, and windows that touch become one.

### 2. What a window function sees

| | Keeps | Knows |
|---|---|---|
| `reduce`, `aggregate` | one value per window | the values |
| `process` | every event of the window | the events, the window, the key |
| `aggregate` with a `ProcessWindowFunction` | one value per window | the value, the window, the key |

Events reach a window in no particular order. The time of the first event is the smallest one, not the first one you see.

Prefer `aggregate` when a few numbers are enough: `process` alone keeps every event in state until the window closes. When Flink merges two session windows, it calls the aggregate's `merge` to make one value of the two.

### 3. Lateness beyond the watermark

The watermark's bound (L2) decides when a window fires **first**. `allowedLateness` decides how long the window stays **after** that. While it stays, every late event makes it fire again with the corrected result. An event that comes after that is dropped, or goes to a side output.

![A timeline of one window. It fires when the watermark passes its end, fires again for a late event during the allowed lateness, and is gone after that.](../figures/l3-lateness.svg)

1. The watermark passes the end of the window. It fires for the first time.
2. A late event arrives while the window is still there.
3. The window fires again, with the corrected result.
4. The allowed lateness is over, and the window's state is deleted.
5. An event that comes now finds no window.

### 4. Three things to do with a late event

1. **Drop it.** The default. Fine if nobody misses it, and somebody should count them.
2. **Correct the result.** The sink must be able to replace a result: a key per window, and readers that take the newest row.
3. **Put it aside.** `sideOutputLateData(tag)` sends what no window takes to another stream, for a table that is repaired later.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L3-1 Three kinds of windows

One player does something at 0, 5, 12, 40, 47, and 70 seconds. Draw the windows and count the events in each:

| Windows | Your answer |
|---|---|
| tumbling, 15 s | |
| sliding, 30 s, every 15 s | |
| session, gap 15 s | |

`PlaySessionsTest` feeds this evening to the job. Run it with the starter's windows, print the results, and then try the other two assigners:

```bash
./gradlew :levels:L3-sessions-and-stragglers:sessions:test
```

### 🗺️ L3-3 Where do the late ones go?

```java
static final OutputTag<GameEvent> TOO_LATE = new OutputTag<>("too-late") {};

SingleOutputStreamOperator<Bar> bars = events.keyBy(...).window(...)
        .sideOutputLateData(TOO_LATE)
        .aggregate(new Count(), new ToBar());
bars.getSideOutput(TOO_LATE).print();
```

The output of `print()` is in the TaskManagers' logs:

```bash
kubectl -n flink logs -l app=flink,component=taskmanager --tail=-1 | grep -c ' of p0'
```

## Test without the lab

```bash
make test L=L3
```

## What changed since the book

- Evictors and custom triggers still exist, and are rarely the answer: `allowedLateness` and a `KeyedProcessFunction` (L4) cover most cases.
- Flink SQL has the same windows as table functions: `TUMBLE`, `HOP`, `CUMULATE`, and `SESSION` (L10).
- Asynchronous state in Flink 2.x makes big windows on remote storage practical (L14).

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What does lateness cost?** Every window's state for that much longer, and one more output record per late event. Its state goes when the watermark passes the window's end plus the lateness.

**What if a late event joins two sessions?** Then two results that were already written are wrong. The merged session replaces the first one if it has the same key (same player, same start), and the second must be deleted. This level avoids that case: sessions are only written once no late event is expected.

**Why not compute sessions in a batch every night?** You can, and many teams do; `MATCH_RECOGNIZE` or window functions in SQL do it well. You get them in the morning. The job here has them 17 seconds after the player left.

**Fire early instead?** A trigger can emit a preliminary count every second before the window is complete. Dashboards like it, for the same reason: they can replace what they showed.
