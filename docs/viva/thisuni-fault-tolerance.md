# Fault tolerance: viva page (Thisuni)

## 1. How are failures detected?
- A dead worker: it sends a heartbeat every 1 s. The leader checks every 500 ms. With no
  heartbeat for more than 10 s, the leader proposes EXPIRE_CLAIM. Detection takes about 10 s.
- A dead leader: followers stop receiving Raft heartbeats. After a random 150 to 300 ms they
  start an election.
- A crash and a slow network look the same. A detector can only suspect a failure.

## 2. Why these lease times?
- Short lease: fast recovery, but a healthy worker on a slow network can lose its job.
- Long lease: fewer wrong expiries, but a dead worker's job waits longer.

## 3. What if the old worker is still alive?
- Each claim has a fencing token. A new claim gets a higher token.
- The state machine rejects a result with an old token (STALE_TOKEN).
- A task can still run twice. Only one result is accepted.

## 4. How does a job survive a leader change?
- Job states are changed only by commands in the Raft log.
- Lease renewals are only in the old leader's memory. The new leader gives each running job
  one new full lease.
- The worker sends its result again, with the same token, to another scheduler.

## 5. How does the client avoid a second job?
- It retries with the same requestId, up to 10 times, with backoff from 100 ms to 2 s.
- The state machine returns the saved job for a known requestId.
- If all tries fail, the outcome is unknown, not "failed".

## 6. Limits on retries
- 3 task failures, or 5 expired leases, make a job FAILED.

## 7. What is tested, and what is not yet?
- Tested with fake or in-JVM nodes: client retry, lease expiry, worker handlers, and
  election with one leader, a stopped leader and an isolated leader.
- Not yet tested: a full job on 3 running schedulers, fault scripts on Docker, and a worker
  crash during a job. No failover times are measured yet.
