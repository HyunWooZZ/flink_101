# L12 · The Operator

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 9 (deployment modes, highly available setups) and chapter 10, then the Flink Kubernetes Operator's [Job management](https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-release-1.16/docs/managing/job-management/)<br>
> 🎯 Quests: [L12-1](../quests/L12-1.md) 🟢 · [L12-2](../quests/L12-2.md) 🔵 · [L12-3](../quests/L12-3.md) 🗺️ · [L12-4](../quests/L12-4.md) 💀 · [L12-5](../quests/L12-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The studio has eleven jobs now, all in one session cluster, all uploaded by hand, by you. Last week one of them filled the disk of a TaskManager and took three others with it. And your release checklist from L7 has five steps, which is four more than anybody follows at three in the morning.

This level starts the **Flink Kubernetes Operator** in the lab. Your work is one YAML file.

## Core ideas

### 1. Session or application

| | Session cluster | Application cluster |
|---|---|---|
| Runs | many jobs | one |
| `main()` runs | on submission | in the JobManager, when it starts |
| A sick job | hurts its neighbors | hurts itself |
| Flink's version | the same for all | per job |
| Start of a job | seconds | a minute: it brings its machines |
| Good for | short queries, tests, the SQL client | production |

### 2. The operator

A `FlinkDeployment` describes the cluster and the job you **want**: image, resources, configuration, jar, parallelism. The operator compares it with what is there and acts until both agree. A release is a changed file. `kubectl apply` returns at once; the status of the resource tells you how it went.

### 3. Upgrade modes

| `upgradeMode` | At an upgrade | Needs |
|---|---|---|
| `savepoint` | stop with a savepoint, start from it | a job that runs, a savepoint directory |
| `last-state` | stop, start from the newest checkpoint | high availability, or a job whose checkpoints can still be asked for |
| `stateless` | stop, start from nothing | nothing |

All but the last need checkpoints that outlive the pods. If the job is too sick for a savepoint, `savepoint` falls back to the newest checkpoint, but only with high availability.

![The three upgrade modes: savepoint starts from a new savepoint, last-state from the newest checkpoint, stateless from nothing.](../figures/l12-modes.svg)

1. `savepoint`: the job takes one when it stops. The new version goes on exactly there.
2. `last-state`: the new version starts from the newest checkpoint and reads again what came after it.
3. `stateless`: the new version starts empty.

### 4. When a release is bad

A new version that cannot start leaves you without a job. The operator can go back to the last stable version by itself (`kubernetes.operator.deployment.rollback.enabled`, which needs high availability). With `FlinkBlueGreenDeployment`, the new version runs next to the old one until it has proven itself. And a `FlinkStateSnapshot` takes a savepoint on demand or on a schedule: the one you will want on the day the state itself is wrong.

### 5. High availability

When a JobManager dies, Kubernetes starts another pod. In an application cluster it runs `main()` again, which would start a **new** job from nothing. With high availability, it first looks into its store (a ConfigMap with pointers, and a directory in object storage), finds the job that ran, and goes on from its newest checkpoint.

![A JobManager pod that is replaced. Without high availability main() starts a new job from nothing; with it, main() finds the job that ran and its newest checkpoint.](../figures/l12-ha.svg)

1. The pod dies, and Kubernetes starts another. It runs `main()`, which starts a job from nothing.
2. With high availability, the JobManager keeps pointers to the job and its newest checkpoint in a store.
3. The new pod runs `main()`, too, but looks there first and goes on with the old job.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L12-1 A job as a resource

Run `quest check L12-2`, and look around in another terminal while it runs:

```bash
kubectl -n flink get flinkdeployment,deployment,pods,services,configmaps -l app=player-totals
kubectl -n flink get flinkdeployment player-totals -o jsonpath='{.status}' | jq '{lifecycleState, jobStatus, jobManagerDeploymentStatus, error}'
kubectl -n flink logs deployment/flink-kubernetes-operator --tail=30
```

The application's own web UI is at <http://localhost:30882>. quest deletes the deployment after the run.

### 🗺️ L12-3 Three ways to run it

| | Session | Application (operator) | Managed service |
|---|---|---|---|
| Isolation between jobs | | | |
| A release | | | |
| Upgrade of Flink itself | | | |
| Who is on call | | | |
| Cost for eleven small jobs | | | |

## What changed since the book

- The operator did not exist (1.0 came in 2022). Per-job mode on YARN and friends is gone in 2.x; **application mode** replaced it.
- High availability no longer needs ZooKeeper on Kubernetes: ConfigMaps do it.
- The operator has an **autoscaler** that changes the parallelism of each operator by its load (L15).

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Which upgrade mode?** `last-state` for most jobs: it also works when the job is in trouble, and it is fast. `savepoint` when the state backend changes, or when you want a point to come back to. `stateless` only for jobs that remember nothing.

**How do jobs in a session cluster hurt each other?** They compete for slots, share the memory, the disk, and the JVM of a TaskManager, and share the JobManager. And they all must agree on a version of Flink.

**A release that crashes in a loop?** By default it keeps crashing, with ever longer pauses. Turn rollback on, or use blue/green deployments, and alert on `lifecycleState`.

**Without the operator?** Flink's native Kubernetes integration (`flink run-application`) starts the same cluster from the command line. Then upgrades, rollbacks, and savepoints are yours again. In the lab, the operator is installed without its webhook, which would check resources before they are accepted and needs cert-manager.
