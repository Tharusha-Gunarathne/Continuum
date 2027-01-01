# Admin Fault Injection API Contracts

These test endpoints manage the set of scheduler peers blocked by the local node's outgoing gRPC filter. Each request affects only the scheduler that receives it. To create a two-way partition, block the opposite group on every affected scheduler. Heal each affected scheduler after the test.

## Configuration

Keep fault injection disabled by default. Enable it only in a test or demo environment. The controller registers its routes when `continuum.faults.enabled=true`. The scheduler should map the team's `FAULTS_ENABLED` environment variable to that property in `application.yml`.

```yaml
continuum:
  faults:
    enabled: ${FAULTS_ENABLED:false}
```

If the property is false or absent, Spring does not register the controller. Requests normally return HTTP 404 unless another route or security rule handles them.

## 1. Block outgoing calls to peers

`POST /admin/faults/partition`

Send a JSON object containing the scheduler peer IDs to block. Each request replaces the previous set. For this example, the target is scheduler `node-1` on port 8081. Substitute your scheduler's port and configured peer IDs if they differ.

**Request body**

```json
{"blockedPeers":["node-2","node-3"]}
```

**PowerShell**

```powershell
'{"blockedPeers":["node-2","node-3"]}' | curl.exe -i -X POST "http://localhost:8081/admin/faults/partition" -H "Content-Type: application/json" --data-binary "@-"
```

**Success** — HTTP 200 OK with an empty body. The local filter now blocks `node-2` and `node-3`. This response confirms the filter update. Verify network isolation separately with the running cluster.

## 2. List blocked peers

`GET /admin/faults`

No request body is required.

**PowerShell**

```powershell
curl.exe -i "http://localhost:8081/admin/faults"
```

**Success** — HTTP 200 OK with a JSON array of peer IDs. The order may vary. After the partition example, a valid response is

```json
["node-2","node-3"]
```

## 3. Heal the local partition

`POST /admin/faults/heal`

Send the request without a body. The scheduler clears all peers from its local block list.

**PowerShell**

```powershell
curl.exe -i -X POST "http://localhost:8081/admin/faults/heal"
```

**Success** — HTTP 200 OK with an empty body. Repeat the GET request to confirm the result is `[]`.

## Other fault operations

Clock offset and node pause are outside the three routes described above. The planned routes are `POST /admin/faults/clock-offset` and `POST /admin/faults/pause`. Like the routes above, each call goes directly to the scheduler that it affects, so no `nodeId` field is needed. Confirm their payloads and responses with the relevant implementations before using them in a demo.

## Safety and testing

- Restrict access to authorized testers, log fault operations and keep fault injection disabled in production.
- Run the three examples in order and repeat GET after healing. Inspect the blocked set before and after healing.
- Test with fault injection disabled and confirm that the routes are unavailable.
- Check malformed requests and unknown peer IDs separately. The controller does not validate IDs against cluster membership.

## Leases

A lease is a worker's time-limited right to run one job.

1. A worker sends a Heartbeat every 1 s. It lists each running job with its fencing token.
2. The lease time is 10 s.
3. The leader renews a lease only if the job is RUNNING and both the worker ID and the fencing token match.
4. Renewal is soft state on the leader. It does not go through Raft.
5. The leader measures the lease with monotonic time, so a change of the wall clock does not expire it.
6. When a lease ends, the leader proposes EXPIRE_CLAIM(job_id, fencing_token, now_millis). Only this goes through Raft. The state machine counts the expired leases of each job. At the 5th expiry the job becomes FAILED, otherwise it becomes QUEUED again. This limit is separate from the limit of 3 failures.
7. A new leader reads all RUNNING jobs with runningJobs() and gives each one new full lease, because it does not know the old renewals.
