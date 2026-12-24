# L10 In SQL — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L10-1 Prediction

> `SELECT event_type, COUNT(*) FROM game_events GROUP BY event_type` on a topic that never ends: what does Flink print, and when?

## L10-1 Observation

> What do the +I, -U, and +U in the first column mean? How many rows did one new event cause?

## L10-2 Prediction

> Two players spent the same in a window. What does ROW_NUMBER do if you only order by the sum?

## L10-3 Comparison

> Operators of the plan, and what each does. What did the planner do that you would not have thought of?

## L10-4 Prediction

> The profiles topic is silent for half a minute. What does a join wait for that asks "what was the tier at 20:00:12"?

## L10-4 Retrospective

> Explain the difference between your join and a plain JOIN to somebody in marketing, with one purchase as the example.

## L10-5 Quiz 1

> Which queries produce updates, and which sinks can take them?

## L10-5 Quiz 2

> What limits the state of a plain JOIN of two streams, and what can go wrong when you limit it?

## L10-5 Quiz 3

> When would you write a job in SQL, and when with the DataStream API?
