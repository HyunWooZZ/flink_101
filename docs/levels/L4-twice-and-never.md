# L4 · Twice and Never

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 6, "Process Functions", and chapter 7, then Flink's [Working with state](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/fault-tolerance/state/)
> 🎯 Quests: L4-1 🟢 · L4-2 🔵 · L4-3 🗺️ · L4-4 💀 · L4-5 🧠
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

## The story

Two complaints on one day. Marketing counts more logins than there are players: a game server that gets no answer sends its event again. And player support hears about matches that froze, days later, from angry mails. The first problem is something that came **twice**, the second something that **never** came. Windows are no help with either. You need a function that remembers, and one that notices silence.

## Core ideas

### 1. State belongs to a key

A `KeyedProcessFunction` is called for every record, and its state is that of the record's key. There is one function object per task and thousands of keys; Flink switches the state for you.

```java
private transient ValueState<Integer> n;            // one field ...

public void open(OpenContext ctx) {
    n = getRuntimeContext().getState(new ValueStateDescriptor<>("n", Integer.class));
}

public void processElement(GameEvent e, Context ctx, Collector<String> out) throws Exception {
    Integer before = n.value();                      // ... another value per key
    n.update(before == null ? 1 : before + 1);
}
```

### 2. Timers

`ctx.timerService().registerEventTimeTimer(t)` calls `onTimer` for the current key when the **watermark** passes `t`. That is how a job notices that something did not happen: remember what you expect, set a timer, and look when it fires. Timers are saved in checkpoints. There is at most one per key and time, so registering the same one twice is harmless.

### 3. State that forgets

State stays until somebody removes it. In a job that runs for months, "until somebody removes it" is the most important sentence about state.

| | Time to live (TTL) | A timer that calls `clear()` |
|---|---|---|
| Set up | in the state's descriptor | in your code |
| Clock | the wall (processing time) | event time or the wall |
| While the job is down | the clock goes on | event time stands still |
| Exact moment | no: gone from reads after the time, from storage later | yes |
| Cost | a timestamp per value | a timer per key |

### 4. Nothing arrives in order

Events of one match come through one partition, and still a late start can arrive after its end. Before you write a process function, write down every order its inputs can come in, and what the state holds in each. Deciding when a timer fires, instead of when a record arrives, makes most of these cases the same.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L4-1 What one key remembers

Take the function from section 1, on a stream keyed by player, and fill in the table:

| Event | Key | `n` before | `n` after |
|---|---|---|---|
| login of p1 | | | |
| login of p2 | | | |
| match_start of p1 | | | |
| match_end of p1 | | | |
| logout of p2 | | | |

Then put the function into a test next to `CleanEventsTest`, let it emit `key + " " + n`, and run it with `make test L=L4`.

### 🗺️ L4-3 TTL or timer?

| | State after the run (`state` in quest's output) | Lines | Forgets too early when ... |
|---|---|---|---|
| no cleanup | | | |
| TTL | | | |
| timer | | | |

## Test without the lab

```bash
make test L=L4
```

## What changed since the book

- `open(Configuration)` became `open(OpenContext)`.
- TTL can also be set per table in SQL (`table.exec.state.ttl`, or a `STATE_TTL` hint).
- Flink 2.x has a second set of state interfaces (State V2) whose reads can be **asynchronous**, for state that lives in remote storage. The ones here remain and work the same.

## Why this way? / Other options

**Keyed by event ID: isn't that a key per event?** Yes, and that is fine. A key exists only as long as it has state or timers. What matters is that they go away.

**What happens to timers in a crash?** They come back with the checkpoint. One that was due in the meantime fires as soon as time moves on. So timers can be late, never early.

**What about a duplicate after the horizon?** It passes. Exact deduplication over unlimited time needs unlimited state. Ask how late a copy can really come, and make the horizon a comfortable multiple of it.

**What if the job is down for longer than the horizon?** With a TTL of 20 seconds, an outage of 25 uses it up: the job comes back, finds that it remembers nothing, and passes the copies that were still on their way. Event time stands still while the job does, so a timer on it does not forget too early. If you use a TTL, make it longer than your longest outage, and pay for the state.

**Could the sink remove duplicates?** If it is keyed, yes: writing the same event ID twice into a table with a primary key changes nothing. That is the best option when you have it. A Kafka topic that people count is not such a sink.

**Pattern matching?** Flink CEP and `MATCH_RECOGNIZE` express "a start that is not followed by an end within 20 seconds" directly. Under the hood they keep state and timers like yours.
