# L15 Three Times the Traffic — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L15-1 Prediction

> 4 ms per event: how many tasks for 400 events per second, and how many for 1,200? How many would you really start?

## L15-1 Observation

> What does the web UI say about busy time? How full would you run a task on purpose?

## L15-2 Prediction

> Which line of the job decides how many tasks there are, and which one decides how many there can ever be?

## L15-3 Comparison

> By hand, reactive, autoscaler, REST: what triggers it, how long it takes, and what can go wrong. Which one for launch night?

## L15-4 Prediction

> Three machines join while the job runs. What happens to its tasks and their state in the next ten seconds? And who reads the partitions that the topic gets later?

## L15-4 Retrospective

> How long from "machines are there" to "job uses them", and what is that time made of?

## L15-5 Quiz 1

> The maximum parallelism of a running job is 128, and you want 200. What are your options?

## L15-5 Quiz 2

> The topic has 8 partitions. Does parallelism 16 make sense?

## L15-5 Quiz 3

> When should a job scale down, and why is that harder than up?
