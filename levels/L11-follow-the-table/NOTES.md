# L11 Follow the Table — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L11-1 Prediction

> The job starts while the table is being changed. How can it copy every row once and not miss a change that happens in between?

## L11-1 Observation

> What did an update and a delete look like in the SQL client? What does PostgreSQL say about the replication slot?

## L11-2 Prediction

> The job runs, reads every row, and the Iceberg table is empty. Why?

## L11-3 Comparison

> Files and snapshots after one run, and what a day would leave. Flink CDC, Debezium with Kafka, and a nightly export: when which?

## L11-4 Prediction

> The machine dies while half the table is copied. Which half is copied again? And a player goes from level 3 to level 4: which rows of level_stats change, and to what?

## L11-4 Retrospective

> What would you watch in production: in the job, in PostgreSQL, and in the table?

## L11-5 Quiz 1

> The job is off for a weekend. What happens in PostgreSQL, and what can you do about it?

## L11-5 Quiz 2

> How does an upsert get into a table whose files are never changed?

## L11-5 Quiz 3

> The game team adds a column to players. What happens to your job?
