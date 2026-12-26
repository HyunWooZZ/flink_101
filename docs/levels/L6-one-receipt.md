# L6 · One Receipt

> 📖 Read first: *Stream Processing with Apache Flink*, chapter 8, "Application Consistency Guarantees" and "Transactional Writes", then Flink's [Kafka connector: fault tolerance](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/#fault-tolerance)<br>
> 🎯 Quests: [L6-1](../quests/L6-1.md) 🟢 · [L6-2](../quests/L6-2.md) 🔵 · [L6-3](../quests/L6-3.md) 🗺️ · [L6-4](../quests/L6-4.md) 💀 · [L6-5](../quests/L6-5.md) 🧠<br>
> ▶️ Every quest has a page (linked above) with its targets, steps, pictures, and commands; `quest show` prints the short version. New to SLOs? [How grading works](../slo.md)

## The story

The studio mails a receipt for every purchase. The job behind it is tiny: filter the purchases, write a receipt, done. The mail service sends one mail for every record in `studio.receipts`. Last Tuesday a machine died, and 212 players wrote to support, asking why they had paid twice.

## Core ideas

### 1. Exactly once ends at the sink

After a crash, Flink goes back to the last checkpoint and reads on from there. Its state counts every record exactly once (L5). But the receipts written **after** that checkpoint are in the topic already, and the job writes them again.

![A timeline of a job that writes a receipt after a checkpoint and crashes. It goes back to the checkpoint and writes the same receipt again.](../figures/l6-twice.svg)

1. A checkpoint is complete.
2. The job reads purchase p8 and writes its receipt.
3. It crashes and goes back to the checkpoint, to a moment before p8.
4. It reads p8 again. Its state is right, and the topic has a second receipt.

| Output | After a crash | Fine? |
|---|---|---|
| a total per player, newest row counts | the row is written again | yes: it is the same row |
| a list of receipts | the receipt is there twice | no |

So "exactly once" has two parts: the state inside Flink, and what readers see outside. The second one needs help from the system you write to.

### 2. Two-phase commit

Kafka's help is the **transaction**: records that become visible together, or never. The sink ties one to each checkpoint:

![A timeline of a sink, a checkpoint, a transaction, and its readers. The transaction stays open until the checkpoint that names it is complete, and then becomes visible.](../figures/l6-two-phase.svg)

1. The sink writes the receipts into an open transaction.
2. At the barrier it flushes and notes "7" in the checkpoint. This is phase 1.
3. The checkpoint is complete.
4. Only now the sink commits transaction 7. This is phase 2.
5. Readers that ask for committed data see all of its receipts at once.

A crash before the checkpoint is complete: transaction 7 is aborted, and its records are written again in another one. A crash after it: the job finds "7" in the checkpoint and commits it.

The sink needs a **transactional ID prefix** so that a new attempt recognizes the transactions of the old one. It must be unique per job that writes to the cluster.

Readers must ask for committed data (`isolation.level=read_committed`). quest does. The default of Kafka's consumer is to read everything.

### 3. The transaction's clock

A producer that dies would leave its transaction open forever, and committed-only readers would wait behind it. So transactions have a **timeout**, after which Kafka aborts them. Two limits meet here:

- The sink asks for a timeout of one hour, and a Kafka broker allows 15 minutes unless told otherwise. The sink then fails when it starts.
- A timeout shorter than an outage loses data: the checkpoint is complete, and the transaction it names was aborted.

![A timeline of an outage that is longer than the transaction's timeout. The checkpoint names transaction 7, but Kafka has aborted it when the job comes back.](../figures/l6-timeout.svg)

1. The checkpoint is complete and names transaction 7.
2. The job goes down before it can commit.
3. The timeout runs out, and Kafka aborts the transaction.
4. The job comes back and wants to commit 7, which is gone. It will not write those receipts again: for the checkpoint they are done.

### 4. What it costs

Readers see a result when its checkpoint is complete, so the checkpoint interval is now a part of your delay. Short intervals mean many small transactions. This is the price of the guarantee, and results that can simply be overwritten should not pay it.

### 5. Exactly once begins at the source

The transaction makes one promise: what the job **read** once is visible once. A game server that gets no answer sends its event again, and Kafka keeps both copies. To the job these are two purchases, and it commits a receipt for each, exactly once.

![A timeline of a game server that sends purchase p8 twice. The job reads two records and commits two receipts.](../figures/l6-source.svg)

1. A game server sends purchase p8, and Kafka stores it.
2. The answer gets lost, so the server sends p8 again. Now there are two records.
3. The job reads each record exactly once.
4. It commits a receipt for each, exactly once. The player has two.

| The copy is made by | Who can remove it |
|---|---|
| a restarted job that writes again | the sink's transaction, or a key that readers use |
| a producer that sends again within one session | Kafka's idempotent producer |
| a server that sends the same event again | only somebody who knows the event's ID: your job, with state (L4) |

What your job remembers must outlive its longest outage, or the copies that waited meanwhile pass.

## Quests

`quest show` is the brief for each quest: the traffic, the steps, where the code is, and the SLOs. Below is only what a terminal shows badly: commands, longer reading, and tables.

### 🟢 L6-1 See the other side of a commit

Make the sink exactly-once (L6-2), start `quest check L6-2`, and count the output from two sides in another terminal:

```bash
for i in $(seq 20); do for iso in read_uncommitted read_committed; do
  printf '%-18s' $iso; kubectl -n flink exec kafka-0 -- /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic studio.receipts --from-beginning \
    --isolation-level $iso --timeout-ms 3000 2>/dev/null | wc -l
done; done
```

The transactions themselves:

```bash
kubectl -n flink exec kafka-0 -- /opt/kafka/bin/kafka-transactions.sh --bootstrap-server localhost:9092 list
```

### 🗺️ L6-3 The price of a commit

| Interval | Slowest receipt in L6-2 |
|---|---|
| 1 s | |
| 5 s | |
| 20 s | |

## Test without the lab

```bash
make test L=L6
```

## What changed since the book

- The book builds sinks on `TwoPhaseCommitSinkFunction`. It is gone; sinks implement the `Sink` interface (`sinkTo`) with a writer and a committer.
- `FlinkKafkaProducer.Semantic.EXACTLY_ONCE` became `DeliveryGuarantee.EXACTLY_ONCE`.
- Newer versions of the connector can reuse transactional IDs instead of making a new one per checkpoint (`TransactionNamingStrategy`), which is easier on the broker.

## Why this way? / Other options

> 🚧 **Spoilers.** This section explains choices behind the quests. Read it after you pass them, and compare it with yours.

**Can the JobManager crash between complete and commit?** Yes, and nothing is lost: the names of the transactions are in the checkpoint, and committing twice is harmless.

**What if the job is down longer than the transaction timeout?** Then Kafka aborts transactions that a complete checkpoint already counts on, and their results are missing. Set the timeout above your longest outage, and raise the broker's limit if you must.

**Exactly once into a database?** Usually not with transactions across systems. Make the write **idempotent**: the event ID is the primary key, and a second insert changes nothing. That is simpler, faster, and visible at once. The same goes for Kafka topics whose readers keep the newest record per key.

**Could the mail service remove duplicates?** It could, by event ID, and a careful one would do it as well. The question is how many readers have to be careful.
