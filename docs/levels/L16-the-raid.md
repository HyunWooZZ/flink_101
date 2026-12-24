# L16 · The Raid

> 📖 No new chapters. Open the guides of L5, L6, L9, and L13 again if you need them.
> 🎯 Quests: L16-1 💀 · L16-2 💀 · L16-3 💀 · L16-4 🗺️
> ▶️ Work from `quest show`; it links back to the section each quest needs. New to SLOs? [How grading works](../slo.md)

## The story

Season launch. No new code tonight: quest takes the jobs **you** wrote, as they are in `levels/`, and plays the evening against them. What was good enough for one crash now meets four. If a wave does not pass, fix the job where it lives, and its own level must still pass afterwards.

## Core ideas

### 1. Before you start

Check your three jobs again: L6-4, L9-4, and L13-4 must pass. Then ask each job these questions:

1. What does it remember, and is all of it Flink's state?
2. How old is its newest checkpoint at the worst moment?
3. What does it write twice after a crash, and who notices?
4. What does it wait for, and what happens when that never comes?
5. Which step is the slowest, and how much room is left above it?

### 2. What to write down

- **Architecture**, one page: the jobs, what flows between them, the state and the guarantee of each.
- **A decision record**: the question, the options you had, what you chose, and what you gave up for it. Good candidates are exactly-once or idempotent (L6), asking a service or joining its changes (L9, L10), RocksDB or heap (L14).
- **A postmortem without blame**: a timeline, what the readers experienced, the causes (there are always several), and what changes so that it cannot happen the same way. "The engineer should have been more careful" is not a cause.

## Quests

`quest show` is the brief for each quest: the traffic, the failures, and the SLOs.

## Why this way? / Other options

**Why no combined job?** One job that does everything would share one fate. Three small ones fail, scale, and are released on their own, at the price of reading the topic three times. That is what topics are for.

**What is missing for production?** Alerts on lag in time and on failed checkpoints, dashboards, access control, schemas with rules for changing them, and a rehearsal of exactly this evening. *Kafka Quest* has levels for most of them.
