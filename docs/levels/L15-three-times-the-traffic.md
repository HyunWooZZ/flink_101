# L15 · Three Times the Traffic

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 3, "Scaling Stateful Operators", then Flink's [Elastic scaling](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/deployment/elastic_scaling/)<br>
> 🎯 Quests: [L15-1](../quests/L15-1.md) 🟢 · [L15-2](../quests/L15-2.md) 🔵 · [L15-3](../quests/L15-3.md) 🗺️ · [L15-4](../quests/L15-4.md) 💀 · [L15-5](../quests/L15-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The new season starts on Friday, and marketing expects "a bit more" traffic. The platform team has promised machines, and will add them when they see the load, which is always a little after the load is there. The scoring job was written for a small studio, and somebody has nailed it to the size it had then.

This level restarts the lab's Flink with the **adaptive scheduler**.

## Core ideas

### 1. Capacity is arithmetic

A task can be busy for one second per second. So:

```
tasks = events per second × seconds per event / how busy you allow a task to be
```

Leave room. After an outage the job must read faster than the events come in, or it never catches up. The metric `busyTimeMsPerSecond` tells how busy a task is, and `maxBusyTimeMsPerSecond` finds the one that will be too small first.

### 2. The two numbers of parallelism

**Parallelism** is how many tasks a step has now. **Maximum parallelism** is how many pieces its keyed state is cut into, the **key groups**. A task owns whole key groups. When the job is rescaled, key groups move, and nothing has to be sorted out key by key.

![Eight key groups on two, four, and eight tasks. With twelve tasks there would be no group left for four of them.](../figures/l15-key-groups.svg)

1. Two tasks own four key groups each.
2. Four tasks own two each. The groups move as a whole.
3. Eight tasks own one each.
4. More tasks than groups are not possible.

The maximum belongs to the state. It cannot change without throwing the state away or rewriting it.

### 3. The adaptive scheduler

The default scheduler needs all the slots that the job asks for, or it does not start. The **adaptive scheduler** treats the parallelism as an upper bound: the job starts with the slots there are. When more come, it takes a checkpoint, and starts again from it with more tasks. When a machine is lost, it goes on smaller instead of waiting.

![A timeline of a machine that is lost and comes back. The default scheduler waits for slots; the adaptive one runs with two tasks instead of four meanwhile.](../figures/l15-adaptive.svg)

1. One of two machines is lost, and half of the slots with it.
2. A machine comes back.
3. The default scheduler needs four slots and gets two. The job stands still.
4. The adaptive scheduler goes on with two tasks, and with four when the slots are there again.

It waits a little before it acts, so that ten machines that join one by one do not cause ten restarts (`...executing.resource-stabilization-timeout`, `...cooldown-after-rescaling`). In the lab these waits are seconds.

### 4. Who decides

| | Triggered by | The parallelism comes from |
|---|---|---|
| by hand | you | you: stop with a savepoint, start with another number |
| REST API | a script of yours | `PUT /jobs/<id>/resource-requirements` |
| reactive | machines that come or go | the slots there are |
| the operator's autoscaler | metrics: busy time and backlog | computed for each step |

### 5. When the topic grows

A partition is read by one source task, so a topic with too few partitions limits the source, and somebody will add some. The source asks Kafka for the topic's partitions when the job starts, and again after `partition.discovery.interval.ms`, which is **five minutes** unless you say otherwise. Until then nobody reads the new ones. No task fails, no lag is reported for partitions that the job does not know, and the results are too low.

![A timeline of a topic that gets four more partitions. The job reads only the old ones until its source asks Kafka for the topic's partitions again.](../figures/l15-new-partitions.svg)

1. Somebody adds four partitions, and events arrive there at once.
2. The job does not know them. It reads the old ones and reports no lag and no error.
3. The source asks Kafka again and finds the new partitions. It reads them from their beginning.

A new partition is read from its beginning, whatever the job's starting offsets say, so nothing is lost: it is late. A restart asks right away, which hides the problem on most days.

`Studio.eventsBuilder(args)` is `Studio.events(args)` before its `build()`; `setProperty` sets the interval. Asking costs one request to the brokers.

Keys move, too: Kafka's partitioner takes the hash of the key modulo the number of partitions. A player's newer events can be in another partition than the older ones, and overtake them. Counting does not care. A job that depends on a player's order (L16) needs event time.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L15-1 How many tasks do you need?

Run `quest check L15-2` with the starter code, and read how busy the scoring tasks are:

```bash
JOB=$(curl -s localhost:30881/jobs/overview | jq -r '.jobs[] | select(.state=="RUNNING") | .jid')
for v in $(curl -s localhost:30881/jobs/$JOB | jq -r '.vertices[].id'); do
  curl -s "localhost:30881/jobs/$JOB/vertices/$v/subtasks/metrics?get=busyTimeMsPerSecond" | jq -c .
done
```

### 🗺️ L15-3 Who turns the knob?

While a job runs, ask for other bounds, and watch what happens:

```bash
curl -s localhost:30881/jobs/$JOB/resource-requirements | jq . | tee /tmp/r.json
# edit the bounds in /tmp/r.json, then:
curl -s -X PUT -H 'content-type: application/json' -d @/tmp/r.json localhost:30881/jobs/$JOB/resource-requirements
```

## What changed since the book

- Rescaling was "savepoint, stop, start with `-p`". The adaptive scheduler and the REST endpoint do it in one step.
- The Kubernetes operator has an **autoscaler** that sizes each step by its true processing rate.
- Batch jobs choose their parallelism by themselves (adaptive batch scheduler).

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**128 key groups and 200 tasks?** Impossible without new state: process the topic again, or rewrite a savepoint. Choose the maximum at the start, a few times larger than you can imagine. Flink's default is at least 128.

**More tasks than partitions?** Pointless for the source, useful for what comes after `keyBy`. Set the parallelism per operator, and look at the slow one.

**Scaling down?** Slowly. Each change is a restart. Shrink only after the load has been low for a long time.

**Why not always run big?** Often the right answer. A job that is twice as large as needed costs money every day and survives launch night without a restart. Autoscaling pays off when the difference between day and night is large, or the jobs are many.
