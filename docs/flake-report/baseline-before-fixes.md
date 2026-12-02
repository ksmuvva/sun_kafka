# Repeat-run report

- tests run each time: `ConsumerRunner*Test,DeliveryRulesTest,DeliveryGuaranteesTest,RebalanceTest,DeadLetterTopicFailureTest,LinkingServiceTest,DeadLetterTest,OrderMessagingTest` (57 test cases per run)
- runs: **50**, passed: **47**, failed: **3**
- observed failure rate: **6.0%**
- exact 95% upper bound on the true failure rate: **14.8%**
- duration per run: median 40.0 s, longest 99 s

## Tests that failed

- `RebalanceTest.aSecondConsumerJoiningAndLeavingMidRunKeepsAllFourGuarantees`: failed in 2 of 50 runs
- `DeliveryGuaranteesTest.aMixedWorkloadKeepsAllFourGuarantees`: failed in 1 of 50 runs

## How to read this

A failure rate of 0 in N runs does not prove the tests never fail; the upper bound above is the most a failure rate could be
and still produce this result 1 time in 20. More runs shrink the bound (roughly 3 divided by N when there are no failures).
Runs are sequential on one machine, so this says nothing about failures that only appear under heavy parallel load or on
other hardware.
