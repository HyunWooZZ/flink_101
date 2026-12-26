# L11 · Follow the Table

> 📖 Not in the book. Read Flink CDC's [Postgres connector](https://nightlies.apache.org/flink/flink-cdc-docs-release-3.7/docs/connectors/flink-sources/postgres-cdc/) and Iceberg's [Flink writes](https://iceberg.apache.org/docs/latest/flink-writes/)<br>
> 🎯 Quests: [L11-1](../quests/L11-1.md) 🟢 · [L11-2](../quests/L11-2.md) 🔵 · [L11-3](../quests/L11-3.md) 🗺️ · [L11-4](../quests/L11-4.md) 💀 · [L11-5](../quests/L11-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The game keeps its players in PostgreSQL: level, coins, one row each. The analysts want that table next to everything else in the lakehouse. A nightly export is a day old, and asking the game's database directly is forbidden since the incident with the `SELECT *`. Flink can follow the database's own log instead.

This level starts three more parts of the lab: PostgreSQL, the Iceberg catalog Lakekeeper, and a Flink image with the connectors for both. The first start takes a few minutes.

## Core ideas

### 1. Change data capture

A database writes every change to a log before it applies it. **CDC** reads that log: inserts, updates with the old and the new row, deletes. PostgreSQL hands it out through a **replication slot**, which also remembers how far the reader has come.

A new reader first needs the rows that are there already. Flink CDC reads them in **chunks** by primary key, several at once and without locks, and corrects each chunk with the changes that happened while it was read. Finished chunks are part of the checkpoint. After the last one, it follows the log.

To Flink, such a table is a stream of changes, like the ones in L10: `+I`, `-U`, `+U`, `-D`.

### 2. Upserts into Iceberg

An Iceberg table is a list of files that never change, and a **snapshot** says which files are the table right now. To replace a row, the writer adds a file with the new row and a **delete file** that says "earlier rows with this key are gone". The table needs a primary key and `write.upsert.enabled` for that; without them, every change becomes another row.

![The files of a table after a player's level changes from 3 to 4. With data files only, the player is there twice; with a delete file, only the new row counts.](../figures/l11-upsert.svg)

1. Without a key and upsert mode, the new version of a row is one more row.
2. In upsert mode the writer adds a delete file as well: earlier rows with this key are gone.

### 3. Commits come with checkpoints

The sink writes files all the time and commits them when a checkpoint is complete, in one new snapshot. It is the two-phase commit of L6 with files instead of transactions. No checkpoint, no commit, no rows.

![A timeline of a sink that writes files. Each checkpoint makes one new snapshot of the table; a table without checkpoints never shows a row.](../figures/l11-commit.svg)

1. A checkpoint is complete.
2. The files written so far are committed together, as one snapshot. Readers see them from now on.
3. Without checkpoints nothing is ever committed.

### 4. What stays behind

Every commit leaves data files, delete files, and a snapshot. A commit every ten seconds is 8,640 snapshots a day, and readers must merge more and more small files. Somebody has to rewrite files and expire snapshots; Iceberg's Flink module can do it in the same job (table maintenance), or a separate job does. Whoever does it must keep the newest snapshot that the job wrote: there the job finds which checkpoint it committed last.

### 5. One reader, two tables

Every job that follows the log needs a slot of its own, and the database keeps the log for the slowest of them. So one reader should feed every table that you make from it. A script may have several `INSERT INTO` statements: quest puts them into one job (in the SQL client you would write `EXECUTE STATEMENT SET BEGIN ... END;`), and the planner reads a table once that several of them use. One checkpoint then commits all of them.

![Two ways to feed two tables. A job per table needs two slots and a long log for the slower one; one job for both needs one slot.](../figures/l11-one-reader.svg)

1. Two jobs, two slots. The database keeps its log for the slower one, and for as long as that one is down.
2. One job reads the log once and feeds both tables.

An aggregation over a table that changes takes rows back. When a player goes from level 3 to level 4, the source says `-U` with the old row and `+U` with the new one, and `GROUP BY level` answers with a smaller sum for level 3 and a bigger one for level 4. When the last player leaves a level, its row goes (`-D`). The sink must be able to replace and delete, by the key of the **result**.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L11-1 Snapshot, then stream

Run `quest check L11-2` once; it creates the players table. Then open the SQL client in the lab and paste `CREATE TABLE players_source`, with another `slot.name`:

```bash
make lakehouse
kubectl -n flink exec -it deploy/flink-jobmanager -- bin/sql-client.sh
```

```sql
SET 'sql-client.execution.result-mode' = 'changelog';
SELECT * FROM players_source WHERE player_id < 'p0000005';
```

In another terminal, change a row and look at the slots:

```bash
kubectl -n flink exec deploy/postgres -- psql -U studio -c "UPDATE players SET coins = 1 WHERE player_id = 'p0000003'"
kubectl -n flink exec deploy/postgres -- psql -U studio -c "SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"
```

Drop your slot when you are done (`SELECT pg_drop_replication_slot('...')`), or it keeps the log forever.

### 🗺️ L11-3 What a copy costs

In the same SQL client, after creating the catalog `lake` from `players.sql`:

```sql
SELECT committed_at, operation, summary['added-data-files'] FROM lake.studio.`players$snapshots`;
SELECT content, COUNT(*), SUM(record_count) FROM lake.studio.`players$all_files` GROUP BY content;
```

`content` 0 is data, 1 is position deletes, 2 is equality deletes.

| | Fresh | Load on the database | Parts to run |
|---|---|---|---|
| Flink CDC to Iceberg | | | |
| Debezium to Kafka, then to Iceberg | | | |
| nightly export | | | |

### 💀 L11-4 Crash in the snapshot

If a single player differs in the end and everything else is right, play it again before you search your script. In about one of twenty plays in CI, a change that a player went through in the first second of the copy did not arrive in the table, with a script that was right in all the others. We have not found the cause.

## What changed since the book

All of it. In 2019 the usual way was Debezium with Kafka Connect, and lakehouse tables with row-level updates were just beginning.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**What if the job is off for a weekend?** The slot makes PostgreSQL keep the log, until the disk is full. Alert on the slot's lag. `max_slot_wal_keep_size` protects the database, and then a job that was away too long must copy the table again.

**Why not through Kafka?** Do, if more than one reader wants the changes, or if you need to replay them. Directly is one system less.

**A new column?** A SQL job reads the columns it names. Add it in both tables and restart from a savepoint. Flink CDC also has **pipelines** in YAML, which copy whole databases and follow schema changes.

**A history instead of a copy?** Append the changes with their operation and time instead of applying them. It is cheaper to write, answers "how was it last Tuesday", and a view can give the newest rows.
