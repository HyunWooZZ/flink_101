# L14 Too Big for Memory — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L14-1 Prediction

> A TaskManager of the lab has 1,536 MB. How much of that is heap for your state, and how many profiles of 112 KB fit?

## L14-1 Observation

> What does the web UI say about heap and managed memory? What is managed memory doing in a job with a HashMap backend?

## L14-2 Prediction

> When will the starter die: after how many seconds, and with which message?

## L14-3 Comparison

> HashMap, RocksDB, ForSt: size of the checkpoints, delay, memory, and which of your jobs should use which.

## L14-4 Prediction

> The new TaskManager is empty. Where does its half of 1.1 GB come from, and how long will that take?

## L14-4 Retrospective

> Divide the outage into its parts. Which part grows with the state?

## L14-5 Quiz 1

> A read from RocksDB is a hundred times slower than one from a HashMap. Why do most big jobs use it anyway?

## L14-5 Quiz 2

> An incremental checkpoint uploads 20 MB of 1.1 GB of state. What must not be deleted, and who takes care of it?

## L14-5 Quiz 3

> The job runs in a container with 2 GB, and Kubernetes kills it with OOMKilled. There is no Java exception. What do you look at?
