# L12 The Operator — Notes

> Lines starting with `>` are questions. Write your answer below each one in your own words.
> Wrong predictions are fine. They are the ones you will remember.

## L12-1 Prediction

> You apply one FlinkDeployment. Which Kubernetes objects will exist afterwards, and who made each of them?

## L12-1 Observation

> What did the operator create, and what did the JobManager create? What does the status of the FlinkDeployment tell you?

## L12-2 Prediction

> The starter says upgradeMode: stateless. What will the counts show after the release, and what would they show if the topic only kept one hour?

## L12-3 Comparison

> Session cluster, application cluster, managed service: isolation, cost, releases, who is on call. Your recommendation for the studio:

## L12-4 Prediction

> The JobManager's pod dies. Who starts a new one, and how does that one know which job it runs and where the job was?

## L12-4 Retrospective

> What would still wake somebody up at night with your deployment?

## L12-5 Quiz 1

> savepoint, last-state, stateless: what does each do at an upgrade, and what does each need?

## L12-5 Quiz 2

> Two jobs share a session cluster. Name three ways in which one can hurt the other.

## L12-5 Quiz 3

> A release crashes in a loop. What does the operator do, and what do you want it to do?
