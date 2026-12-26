# L16 · The Raid

> 📖 No new chapters. Open the guides of L2 to L6, L9, L13, and L15 again if you need them.<br>
> 🎯 Quests: [L16-5](../quests/L16-5.md) 🔵 · [L16-1](../quests/L16-1.md) 💀 · [L16-2](../quests/L16-2.md) 💀 · [L16-3](../quests/L16-3.md) 💀 · [L16-4](../quests/L16-4.md) 🗺️<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Season launch. One job is still missing, and this time there is no starter code: you begin with an empty directory. Then the doors open, and quest takes the jobs **you** wrote in earlier levels, as they are in `levels/`, and plays the evening against them. What was good enough for one crash now meets four, and each wave asks for one thing that the job's own level did not, but another level did. Fix the job where it lives. Its own level must still pass afterwards.

## Core ideas

### 1. Before you start

Check your three jobs again: L6-4, L9-4, and L13-4 must pass. Then ask each job these questions:

1. What does it remember, and is all of it Flink's state?
2. How old is its newest checkpoint at the worst moment?
3. What does it write twice after a crash, and who notices?
4. What does it wait for, and what happens when that never comes?
5. Which step is the slowest, and how much room is left above it?
6. What could the input or the outside world do tonight that it did not do in the job's own level?

### 2. A job from an empty directory

**What it must do.** A player who wins three matches in a row gets a badge, and then the count starts again at zero. A lost match does the same without a badge.

- Matches count in the order in which they **ended** (`event_time`), not in which their events arrive. Events come up to two seconds late. Two matches of a player that end in the same millisecond count in the order of their `event_id`.
- One event in twenty comes twice. A copy is no second win.
- A row of the output is JSON with `match_id` (the third match) and `player_id`. Its key is `match_id`, and the newest row counts.
- Two records in a hundred are not events. They go to the dead-letter topic **byte for byte**, and a counter called `dead_letters` says how many there were.

**What quest does with it.** It builds the Gradle project `levels/L16-the-raid/badges`, runs its unit tests, and starts the jar's main class with `--brokers`, `--input`, `--output`, `--dead-letters`, and `--group`.

```
levels/L16-the-raid/badges/
  build.gradle.kts                 names the main class; every other level's job has one
  src/main/java/job/Badges.java
  src/test/java/job/BadgesTest.java
```

**What you may use.** `studio.GameEvent`, `studio.Json` (`Json.event` returns null for what is not an event), and in tests `studio.testkit.MiniJob`. Leave `studio.Studio` alone: its source throws away what it cannot read, and writing a source and a sink yourself is half of this quest. Open it afterwards and compare.

| Part | Ask yourself | Documentation |
|---|---|---|
| source | What does a deserializer return for bytes that are no event, so that nobody loses them? | [Kafka source](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/#deserializer) |
| clock | Where does it have to run, so that a partition that is read faster after a crash does not make the other one late? | [Watermarks and the Kafka connector](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/event-time/generating_watermarks/#watermark-strategies-and-the-kafka-connector) |
| dead letters | One function, two outputs. Which one is typed how? | [Side outputs](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/side_output/) |
| metric | Who counts, and what is its value after a restart? | [Metrics](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/ops/metrics/#registering-metrics) |
| order | When is it certain that no earlier match is still on its way? | [Process function](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/operators/process_function/) |
| sinks | Which guarantee does each of them need, given its readers? | [Kafka sink](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/#serializer) |
| recovery | What does Flink need from the job to start it again where it was? | L5 |
| tests | Which cases would you ask about if somebody else had written this? | [Testing](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/datastream/testing/) |

Begin with a job that reads events and writes them out again, and see it run with `quest check L16-5`. Then add one part at a time.

Two things that no question above would tell you. Write serializers and deserializers as classes: Flink asks them for their type when you submit the job, a lambda has none to show, and Flink refuses it (`InvalidTypesException`). And a unit test that builds the whole graph and calls `env.getStreamGraph()` finds that mistake and most others of its kind in seconds, without the lab.

### 3. What to write down

- **Architecture**, one page: the jobs, what flows between them, the state and the guarantee of each.
- **A decision record**: the question, the options you had, what you chose, and what you gave up for it. Good candidates are exactly-once or idempotent (L6), asking a service or joining its changes (L9, L10), RocksDB or heap (L14).
- **A postmortem without blame**: a timeline, what the readers experienced, the causes (there are always several), and what changes so that it cannot happen the same way. "The engineer should have been more careful" is not a cause.

## Quests

`quest show` is the brief for each quest: the traffic, the failures, and the SLOs. A quest's number is its name and not its place: L16-5 comes first.

## Test without the lab

```bash
./gradlew :levels:L16-the-raid:badges:test
```

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Why no combined job?** One job that does everything would share one fate. Three small ones fail, scale, and are released on their own, at the price of reading the topic three times. That is what topics are for.

**What is missing for production?** Alerts on lag in time and on failed checkpoints, dashboards, access control, schemas with rules for changing them, and a rehearsal of exactly this evening. *Kafka Quest* has levels for most of them.
