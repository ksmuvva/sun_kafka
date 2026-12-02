# Repeat-run report

- tests run each time: `ConsumerRunner*Test,DeliveryRulesTest,DeliveryGuaranteesTest,RebalanceTest,DeadLetterTopicFailureTest,LinkingServiceTest,DeadLetterTest,OrderMessagingTest,LinkingStubTest` (58 test cases per run)
- runs: **50**, passed: **50**, failed: **0**
- observed failure rate: **0.0%**
- exact 95% upper bound on the true failure rate: **5.8%**
- duration per run: median 41.0 s, longest 43 s

## How to read this

A failure rate of 0 in N runs does not prove the tests never fail; the upper bound above is the most a failure rate could be
and still produce this result 1 time in 20. More runs shrink the bound (roughly 3 divided by N when there are no failures).
Runs are sequential on one machine, so this says nothing about failures that only appear under heavy parallel load or on
other hardware.
