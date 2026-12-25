# L7 Ship It — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L7-1 Prediction

> You stop the job with a savepoint, wait a minute, and start it again. Which events are missing in the counts?

## L7-1 Observation

> What does the savepoint's directory hold, and how big is it? What did the job do first after the restart?

## L7-2 Prediction

> Compare v1 and v2 as shipped. What will go wrong at the release, and will anybody notice?

## L7-3 Comparison

> New operator, new key, removed field, other parallelism: which ones start from the savepoint, and what did the others say?

## L7-4 Prediction

> Version 2 has a bug, and you must go back to version 1. What do you need for that, and what do you lose?

## L7-4 Retrospective

> Write a checklist of five lines for releasing a job with state.

## L7-5 Quiz 1

> A colleague forgot uid() in version 1, and it is in production. What can you do?

## L7-5 Quiz 2

> Why is Java serialization, or Kryo, a bad choice for state?

## L7-5 Quiz 3

> What is allowNonRestoredState for, and when is it dangerous?

## L7-6 Prediction

> The job reads 40,000 events of 2,000 players. How many rows does it write as a streaming job, how many as a batch job, and when does each of them stop?
