# L9 Ask Outside — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L9-1 Prediction

> 50 ms per lookup, two tasks, about 160 finished matches per second. How long does the job need for one minute of traffic?

## L9-1 Observation

> What did busy and backpressured show, and which box is the slow one?

## L9-2 Prediction

> How many requests must be on their way at any moment to keep up? (Hint: rate times latency.)

## L9-3 Comparison

> Capacity 1, 10, 100, 1,000: slowest result, and most requests at once. What does the service's owner say to 1,000?

## L9-4 Prediction

> Latency goes from 50 ms to 800 ms, and 30% of requests fail. How many requests are on their way now, with retries?

## L9-4 Retrospective

> What happens in your job when the service is down for an hour? Is that what you want?

## L9-5 Quiz 1

> Why does the job not simply run with parallelism 50?

## L9-5 Quiz 2

> A checkpoint is taken while 100 requests are on their way. What is saved, and what happens to them after a crash?

## L9-5 Quiz 3

> When would you put the profiles into the job instead of asking for them?
