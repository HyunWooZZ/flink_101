# Flink Quest

Learn Apache Flink by keeping a game studio's streaming jobs right while machines die.

You own the streaming jobs of **Partition Studio**. Game servers send logins, matches, and purchases to Kafka; your jobs turn them into totals, alerts, and tables. `quest` plays the game servers, kills machines while your job runs, and grades what your job wrote against explicit [SLAs and SLOs](slo.md).

- **The book, then today's practice.** Levels follow *Stream Processing with Apache Flink*, then add what changed since 2019.
- **You write the code, without AI.** Starter jobs have `TODO`s that ask questions, and hints point to concepts and official docs.
- **Real failures on a real cluster.** Flink runs on Kubernetes (k3s), and boss fights kill its machines while your job runs.

You need to know what a topic, a partition, a key, and an offset are. Act 1 of [Kafka Quest](https://hyunwoozz.github.io/kafka_101/) teaches that.

## Start

1. Open the [repository](https://github.com/HyunWooZZ/flink_101) in **GitHub Codespaces** (Code → Codespaces → Create) and pick the 4-core machine.
2. Wait for the setup to finish. The first start takes a few minutes while images download.
3. In the terminal:

```bash
quest doctor          # is the lab healthy?
quest status          # levels and progress
quest show            # what to do now: the quest you are on
```

`quest show` says what counts as passing and what to do, step by step, and links to the quest's web page: the same steps with pictures, commands, and background. Then run `quest check <quest>`. All commands are in the [README](https://github.com/HyunWooZZ/flink_101#commands).

!!! tip "Save your Codespaces hours"
    Read the guides here, outside the Codespace, and stop it when you are not running quests.

## Levels

| Level | Book or topic |
|---|---|
| [L1 First Job](levels/L1-first-job.md) | Ch. 1-3 Stateful Stream Processing, Fundamentals, Architecture; Ch. 5 The DataStream API |
| [L2 The Quiet Region](levels/L2-the-quiet-region.md) | Ch. 2 Fundamentals (time semantics), Ch. 6 Time-Based and Window Operators |
| [L3 Sessions and Stragglers](levels/L3-sessions-and-stragglers.md) | Ch. 6 Time-Based and Window Operators (window assigners, late data) |
| [L4 Twice and Never](levels/L4-twice-and-never.md) | Ch. 6 Process Functions, Ch. 7 Stateful Operators and Applications |
| [L5 Survive the Crash](levels/L5-survive-the-crash.md) | Ch. 3 The Architecture of Apache Flink (checkpoints), Ch. 7 Stateful Operators |
| [L6 One Receipt](levels/L6-one-receipt.md) | Ch. 3 Architecture (state consistency), Ch. 8 Reading from and Writing to External Systems |
| [L7 Ship It](levels/L7-ship-it.md) | Ch. 7 Stateful Operators (evolving stateful applications), Ch. 10 Operating Flink (savepoints) |
| [L8 Two Streams](levels/L8-two-streams.md) | Ch. 5 The DataStream API (multistream transformations), Ch. 6 Joining Streams on Time, Ch. 7 Broadcast State |
| [L9 Ask Outside](levels/L9-ask-outside.md) | Ch. 8 Reading from and Writing to External Systems (asynchronous access) |
| [L10 In SQL](levels/L10-in-sql.md) | Not in the book: Flink's documentation on dynamic tables, windows, and joins |
| [L11 Follow the Table](levels/L11-follow-the-table.md) | Not in the book: Flink CDC and Apache Iceberg |
| [L12 The Operator](levels/L12-the-operator.md) | Ch. 9 Setting Up Flink for Streaming Applications, Ch. 10 Operating Flink |
| [L13 The Hot Player](levels/L13-the-hot-player.md) | Ch. 10 Operating Flink and Streaming Applications (monitoring, tuning) |
| [L14 Too Big for Memory](levels/L14-too-big-for-memory.md) | Ch. 7 Stateful Operators (choosing a state backend), Ch. 10 Operating Flink (configuring state backends) |
| [L15 Three Times the Traffic](levels/L15-three-times-the-traffic.md) | Ch. 3 The Architecture of Apache Flink (scaling), Ch. 10 Operating Flink (parallelism, scaling) |
| [L16 The Raid](levels/L16-the-raid.md) | All of it |

What each level teaches: [Level map](curriculum.md). How the course is built: [Design](design.md). 한국어: [레벨 맵](ko/curriculum.md) · [설계](ko/design.md)
