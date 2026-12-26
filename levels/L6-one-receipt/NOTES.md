# L6 One Receipt — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L6-1 Prediction

> With an exactly-once sink and a checkpoint every five seconds: when does a reader of committed data see a receipt? And one that reads everything?

## L6-1 Observation

> How did the two readers differ while the job ran, and after it was killed?

## L6-2 Prediction

> The job has checkpoints and its state is exactly right after a crash. Why can the topic still hold a receipt twice?

## L6-3 Comparison

> 1 s, 5 s, 20 s: the slowest receipt. Which of your outputs need exactly once, and which are fine without?

## L6-4 Prediction

> The machine dies after the checkpoint is complete and before the sink has committed its transaction. Is the receipt lost, doubled, or fine? And what does the sink make of a purchase that the game server sent twice?

## L6-4 Retrospective

> Where did the slowest receipt spend its time?

## L6-5 Quiz 1

> Explain two-phase commit with a checkpoint, a barrier, and a Kafka transaction, in five sentences.

## L6-5 Quiz 2

> The job is down for an hour, and the transaction timeout is 15 minutes. What can go wrong?

## L6-5 Quiz 3

> The receipts go to a database instead of Kafka. How do you get exactly once there without transactions across systems?
