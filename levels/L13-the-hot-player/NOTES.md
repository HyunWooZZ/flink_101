# L13 The Hot Player — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L13-1 Prediction

> 1,500 events per second, 3 ms per write, four tasks. How much of its time is each task busy if the load is even? And with three players who send 80% of the events?

## L13-1 Observation

> Which box is busy, which are backpressured, and which subtask is the one? What did the records received per subtask show?

## L13-2 Prediction

> Would eight tasks help? Would eighty?

## L13-3 Comparison

> Checkpoint duration, aligned and unaligned, under backpressure. Where did the time go, and what did the unaligned ones store in addition?

## L13-4 Prediction

> The hot players' events are in a few partitions. Which tasks would make the fingerprints if you added the call to your map, and how busy would each be? And where are the updates that you hold back when the machine dies?

## L13-4 Retrospective

> How many writes did your job save, and what did the readers pay for it?

## L13-5 Quiz 1

> A box is 100% busy and the one after it is idle. Which one do you look at, and why?

## L13-5 Quiz 2

> Explain salting a key in three sentences, and say when it does not work.

## L13-5 Quiz 3

> Backpressure protects a job. Whom does it hurt?
