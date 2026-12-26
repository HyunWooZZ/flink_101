# L10 · In SQL

> 📖 The book is about the DataStream API. For this level, read Flink's [Dynamic tables](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/concepts/dynamic_tables/), [Window table functions](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/sql/queries/window-tvf/), and [Joins](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/dev/table/sql/queries/joins/)<br>
> 🎯 Quests: [L10-1](../quests/L10-1.md) 🟢 · [L10-2](../quests/L10-2.md) 🔵 · [L10-3](../quests/L10-3.md) 🗺️ · [L10-4](../quests/L10-4.md) 💀 · [L10-5](../quests/L10-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

Nine levels of Java, and then live ops asks for a leaderboard "by tonight". Marketing wants purchases with the player's tier, and has an analyst who knows SQL. Flink SQL runs on the same engine as your jobs, with the same state, watermarks, and checkpoints. What changes is who writes them down: you say what you want, and the planner builds the job.

Your scripts are in `levels/L10-in-sql/sql`. quest runs each one as a single job. (*Kafka Quest* has more Flink SQL: windows, late data, and live detection.)

## Core ideas

### 1. A stream is a table that changes

A topic of events is a table that only grows. A query on it is never finished; its result is a table too, and it changes whenever the input does. Flink passes on the **changes**:

| | Means |
|---|---|
| `+I` | a new row |
| `-U`, `+U` | the old version of a row goes, the new one comes |
| `-D` | the row is gone |

A sink must understand what it gets. A plain Kafka topic takes only `+I`. `upsert-kafka` has a primary key: the newest record of a key is the row.

![A query that changes the row of the player Fox from 1 to 2. A sink with a key keeps the newest row; a plain topic cannot take an old row back.](../figures/l10-changes.svg)

1. The result of the query changes. Flink takes the old row back and sends the new one.
2. A sink with a primary key understands that: one row for Fox, the newest.
3. A plain topic only takes new rows. Flink refuses the query before it runs.

### 2. Windows are table functions

`TABLE(TUMBLE(TABLE t, DESCRIPTOR(event_time), INTERVAL '10' SECOND))` returns the rows of `t` with three more columns: `window_start`, `window_end`, and `window_time`. Group by the first two, and the result of each window is emitted once, when the watermark passes its end. The watermark is part of the table's definition.

### 3. The top N of a window

Number the rows of each window, and keep the first ones:

```sql
SELECT ... FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY <what> DESC) AS place
  FROM <one row per window and player>
) WHERE place <= 3
```

The planner recognizes exactly this shape. An order that can tie is not an order: add columns until no two rows are equal, or the result depends on who came first.

### 4. What runs

`EXPLAIN` in front of a query prints the plan: sources with pushed-down filters, a local and a global aggregation, the exchange between them. It becomes an ordinary job graph. You cannot set `uid`s, so a changed query may not find its old state; `COMPILE PLAN` pins a plan for upgrades.

What L5 said holds here too: without checkpoints a crash loses the state, and `upsert-kafka` writes at least once only with them. A script asks for them with `SET 'execution.checkpointing.interval'`.

### 5. Joining with a table that changes

| | Answers with | Remembers |
|---|---|---|
| `a JOIN b` | the current rows, and corrects earlier results | both sides, forever |
| `a JOIN b FOR SYSTEM_TIME AS OF a.event_time` | the row of `b` that was valid at that time; never corrected | versions of `b` that are still needed |
| `a JOIN b FOR SYSTEM_TIME AS OF a.proc_time` (lookup join) | what an external table says right now | nothing |

For the second one, `b` needs a primary key and a watermark: it is a **versioned table**.

![A timeline of a purchase and a profile that changes from silver to gold later. The regular join corrects the purchase to gold; the temporal join keeps silver.](../figures/l10-temporal.svg)

1. The player becomes gold, after the purchase.
2. The purchase p8 is made while the player is silver.
3. A regular join corrects the earlier result: p8 is gold now.
4. A temporal join answers with the row that was valid at the time of p8, for good.

All three drop a row of `a` that finds no partner. `LEFT JOIN` keeps it, with `NULL`s: a purchase of a player without a profile is still a purchase.

### 6. A table that is silent

A temporal join emits a row when **both** watermarks have passed its time: only then can no older version of the other side come. A table of profiles is silent most of the day, so its watermark stands still, and the join holds everything back. `'scan.watermark.idle-timeout'` in a table's options marks its silent partitions as idle, like `withIdleness` in L2. (`SET 'table.exec.source.idle-timeout'` does it for every table of the job, also for those that should be more patient.) The price is the same as there: a change that arrives late, after its own time, is not seen by the purchases before it.

![A timeline of a purchase stream and a silent profile table. The join holds every row back until the profile table is marked as idle.](../figures/l10-silent.svg)

1. Nobody changes a profile, so the watermark of the profiles stands still.
2. The join has to wait: an older version could still come.
3. After the idle timeout, the silent partitions no longer count.
4. The join goes on with the watermark of the purchases.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L10-1 A table that never ends

Run `quest check L10-2` once so that the topic has data. Then open `make flink-sql`, paste the `CREATE TABLE game_events` statement from `leaderboard.sql`, and:

```sql
SET 'sql-client.execution.result-mode' = 'changelog';
SELECT event_type, COUNT(*) AS n FROM game_events GROUP BY event_type;
```

Stop with `Q`. Then add a window (section 2) and compare the first column.

### 🗺️ L10-3 What the planner made of it

In `make flink-sql`, create both tables of `leaderboard.sql`, and put `EXPLAIN` in front of the `INSERT INTO`. Then run `quest check L10-2` and look at the same job in the web UI.

## What changed since the book

- Flink SQL itself: in 2019 it was young, and the book leaves it out.
- `GROUP BY TUMBLE(...)` is the old window syntax. Window table functions replaced it.
- Flink 2.x adds **process table functions** (your own state and timers inside SQL), **materialized tables** that keep themselves fresh, and delta joins.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Which queries change their mind?** Aggregations and top N without a window, and plain joins. They need a sink with a key. Windows, interval joins, and temporal joins emit a row once.

**What does a plain join remember?** Both inputs, for good. `table.exec.state.ttl` or a `STATE_TTL` hint sets a limit, and rows that find no partner any more are missing without an error.

**SQL or DataStream?** SQL, as long as you can say it in SQL: it is shorter, others can read it, and the planner knows tricks you would have to write. DataStream when you need your own state and timers, or must keep state across versions for years. One job can use both.

**Why not a lookup join with the profile service?** It asks for the tier of now. A replay next week would give last week's purchases next week's tiers.
