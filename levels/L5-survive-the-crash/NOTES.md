# L5 Survive the Crash — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L5-1 Prediction

> The job counts purchases for 2,000 players. How big will a checkpoint be, and what is in it besides the totals?

## L5-1 Observation

> What did the web UI show: size, duration, and which operators have state? What files are in the bucket?

## L5-2 Prediction

> Run the starter in your head: a TaskManager dies after 30 seconds. What happens to the job? What do the totals show at the end?

## L5-3 Comparison

> 1 s, 10 s, 60 s: checkpoints completed, their size and duration, the slowest result. When would you pick which?

## L5-4 Prediction

> The JobManager knows which checkpoint is the newest. What happens to the job when the JobManager dies?

## L5-4 Retrospective

> Which of the three crashes cost the most time, and where did that time go?

## L5-5 Quiz 1

> A checkpoint succeeds, 1,000 more records are processed and written to Kafka, then the machine dies. What do readers of the output topic see?

## L5-5 Quiz 2

> Why can Flink take a checkpoint without stopping the stream? What do the barriers do?

## L5-5 Quiz 3

> What is the difference between a checkpoint and a savepoint, and who owns each?
