# Does the checker catch a broken queue?

Before the final run, the guard on job updates was weakened on purpose and the
fault test run against each build (development settings: 12,000 jobs, seed 99,
database killed every 8 s). Neither change is in the code.

| Build | Condition removed | `ledger` jobs without exactly one effect |
|---|---|---|
| Correct | none | 0 |
| A | the fencing token (`lease_token = $2`) | 0 |
| B | token and `state = 'running'` | **32** (run failed) |

A is worth reading twice. Exactly-once database effects do not come from the
token: they come from the effect committing in the same transaction as a state
change that can only happen once. The token protects something else, the *new*
owner of a reclaimed job: without it a stale worker could fail, release or
extend a lease that is no longer its own. The unit test
`TestStaleWorkerIsFenced` covers that.
