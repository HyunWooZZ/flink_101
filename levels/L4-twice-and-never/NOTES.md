# L4 Twice and Never — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L4-1 Prediction

> For the guide's five events: what does the state hold after each one, and for which key?

## L4-1 Observation

> Where were you wrong? What would a HashMap in a field have held instead?

## L4-2 Prediction

> 800 events per second, and you keep each ID for a minute, an hour, or for good. How much state is that after one evening?

## L4-3 Comparison

> TTL and timer: size of the state, lines of code, and whose clock decides. Which one can promise "never forgets too early"?

## L4-4 Prediction

> The end of a match arrives before its start. What does a job do that starts a timer at every match_start?

## L4-4 Retrospective

> What does your job remember per match, and when is all of it gone?

## L4-5 Quiz 1

> You key by event ID to remove duplicates. How many keys does Flink know after a month?

## L4-5 Quiz 2

> A timer was registered for 20:00:30. The machine dies at 20:00:25 and the job is back at 20:00:50. What happens to the timer?

## L4-5 Quiz 3

> A duplicate comes ten minutes after the first copy. What does your job do, and is that acceptable?
