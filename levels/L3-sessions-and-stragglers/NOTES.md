# L3 Sessions and Stragglers — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L3-1 Prediction

> The guide's evening has events at 0, 5, 12, 40, 47, and 70 seconds. Which windows do you get: tumbling of 15 s, sliding of 30 s every 15 s, sessions with a gap of 15 s?

## L3-1 Observation

> What did the test say, and where was your drawing different?

## L3-2 Prediction

> The starter cuts time into 15-second pieces. What happens to a player who plays for one minute without a pause?

## L3-3 Comparison

> How many events ended up in the side output with bounds of 2 s and 10 s? What would you do with them in production?

## L3-4 Prediction

> A bound of 31 seconds makes every window right. What does it cost, and which SLO fails?

## L3-4 Retrospective

> How often does your job write the same window now? What must be true of the sink and of the readers for that to be fine?

## L3-5 Quiz 1

> A window is kept for lateness after it fired. What does that cost, and when is its state gone?

## L3-5 Quiz 2

> When two events of a player are 20 seconds apart and a third one arrives between them, late, what must a session window do?

## L3-5 Quiz 3

> Why can't a session window be computed with a plain GROUP BY on a truncated timestamp?
