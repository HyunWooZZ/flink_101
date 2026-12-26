# L8 · Two Streams

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 6, "Joining Streams on Time", and chapter 7, "Using Connected Broadcast State", then Flink's [Joining](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/operators/joining/) and [The broadcast state pattern](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/fault-tolerance/broadcast_state/)<br>
> 🎯 Quests: [L8-1](../quests/L8-1.md) 🟢 · [L8-2](../quests/L8-2.md) 🔵 · [L8-3](../quests/L8-3.md) 🗺️ · [L8-4](../quests/L8-4.md) 💀 · [L8-5](../quests/L8-5.md) 🧠 · [L8-6](../quests/L8-6.md) 🔵<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Two teams want more than one event can tell. Game design wants matches, and a match is two events that are up to a minute apart. The fraud team wants to change its rules without waiting for your next release, and a rule is an event as well, one that every task needs to know.

## Core ideas

### 1. Joining is remembering

Two events that belong together never arrive together. One comes first, and the job keeps it until the other is there. So every join on a stream answers one question: **how long do we remember?**

| | Remembers | Forgets |
|---|---|---|
| window join | both sides of a window | when the window closes |
| interval join | both sides | when no partner can come any more |
| connected streams with your own state | what you decide | when you decide |
| broadcast state | one side, completely, on every task | when you remove it |
| regular join (SQL) | everything | never |

### 2. Joining within an interval

`left.intervalJoin(right).between(lower, upper)` pairs a left and a right event with the same key if

```
left.time + lower  <=  right.time  <=  left.time + upper
```

A pair is emitted as soon as both are there. An event leaves the state when the watermark says that no partner can come. A longer interval keeps more, for longer.

![A timeline of a left event that is remembered until the upper bound of its interval. A right event within the interval makes a pair, a later one does not.](../figures/l8-interval.svg)

1. A left event arrives and is remembered.
2. A right event within the interval arrives. The pair is emitted at once.
3. The watermark says that no partner can come any more. The left event leaves the state.
4. A right event whose time is after the upper bound finds nobody.

### 3. Broadcast state

`rules.broadcast(descriptor)` sends every rule to **every** task. Connected with the main stream, the function gets two methods:

- `processBroadcastElement` for each rule. It may write the broadcast state.
- `processElement` for each event. It may only read it.

Broadcast state is a map, is part of every checkpoint, and every task keeps all of it on its heap. It suits rules, settings, and small tables. It does not suit ten million players.

Nothing leaves it by itself. If you remove old entries, decide by the broadcast records alone, so that every task removes the same ones.

### 4. Rules have a time, too

Two tasks receive the same rule at slightly different moments, and a crash moves those moments again. If a rule counts "from when it arrives", the same purchase is judged differently on different days. Give the rule a **time of its own** (`validFrom`), publish it a little before, and judge each event by the rule that held at the event's time. Then the answer depends on the data and not on the network.

![A timeline of two tasks that receive a new rule at different moments. A purchase in between is judged by the old rule in one task and by the new one in the other.](../figures/l8-rule-time.svg)

1. Task 0 receives the new rule.
2. Task 1 receives it a little later.
3. A purchase in between is judged by the task's own moment: by the new rule here, by the old one there.
4. With a time of its own, the rule says from when it holds. Every task gives the same answer.

### 5. Two keyed streams and your own state

Broadcast state is for small tables. If both sides are big, key both by the same thing, and connect them:

```java
purchases.keyBy(p -> p.playerId)
        .connect(profiles.keyBy(p -> p.playerId))
        .process(new KeyedCoProcessFunction<String, Purchase, Profile, Result>() { ... })
```

`processElement1` gets the one stream, `processElement2` the other, and both see the **same keyed state**: that of the current player. Nothing says which one is called first, so each of them must cope with being the first.

| State | Per key | Use it for |
|---|---|---|
| `ValueState<T>` | one value | the newest of something |
| `ListState<T>` | a list: `add`, `get`, `update` | records that wait for something |
| `MapState<K, V>` | a map: single entries are read and written | several versions, or things to find by a name |

A `ValueState` that holds a list or a map works too, and reads and writes all of it for every record. With RocksDB (L14) that is the difference between fast and slow.

Whatever waits needs an end. Decide what happens to a purchase whose profile never comes: a timer (L4) can write it without a tier, and somebody can ask why.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L8-1 Which join is it?

1. Match the start of a match with its end; matches take at most a minute.
2. Add the player's country to every purchase; ten million players, and countries change.
3. Count logins and purchases of the same ten seconds next to each other.
4. Apply a list of 200 forbidden words to the chat; the list changes twice a week.
5. Find purchases without a payment within ten minutes.
6. Pair every purchase with every refund of the same item, however late it comes.

### 🗺️ L8-3 The state of a join

Change the upper bound in `MatchResults`, and read `state` in quest's output.

| Upper bound | State after the run |
|---|---|
| 1 minute | |
| 1 hour | |

## Test without the lab

```bash
make test L=L8
```

## What changed since the book

- `between` takes a `Duration`; `Time` is gone in 2.x.
- Broadcast state still lives on the heap, whatever the state backend is.
- The book connects two keyed streams with a `CoProcessFunction`. `KeyedCoProcessFunction` does the same, and also knows the key when a timer fires.
- Flink 2.x SQL has **delta joins** and **multi-way joins**, which cut the state of regular joins by looking the other side up in a store or by sharing it.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**The six questions:** 1 is an interval join. 2 is keyed state with the newest player record (L8-6), or a temporal join in SQL (L10). 3 is a window join, or better one aggregation over both. 4 is broadcast state. 5 is a process function with a timer, because no join reports what did not come (`LEFT` interval joins in SQL do). 6 needs a regular join and its unlimited state, so ask first whether "however late" is really meant.

**Why may an event not write broadcast state?** All tasks must hold the same copy. An event reaches one task only, so its write would make that copy different from the others.

**What if an event comes before the first rule?** Let it pass, hold it back in keyed state until a rule is there, or load the rules in `open` before the first event. Choose on purpose: the first one is what happens if you do not think about it.

**Rules in a database instead?** Reading them every minute from every task works and is common. You give up two things: every task changes at its own moment, and a replay judges yesterday's purchases by today's rules.
