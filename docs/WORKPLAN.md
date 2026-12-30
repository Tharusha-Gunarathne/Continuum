# Continuum — Team Workplan

Period: Friday 11 December 2026 to Friday 15 January 2027 (36 days).
Writing style: ASD-STE100 (short sentences, active voice, one term per thing).

---

## 1. How to use this plan

1. Read sections 2 to 5 one time before you start.
2. Each day, find your name in the daily table (section 7). Do your task for that day.
3. If you finish early, do the next task. Do not start stretch work before the week goal is complete.
4. If you are blocked for more than 1 day, tell the team in the group chat on the same day.
5. At the end of each day, send a 3-line update to the group chat:
   - `Done:` what you completed.
   - `Next:` what you will do tomorrow.
   - `Blocked:` what stops you (write "nothing" if nothing stops you).
6. Each Saturday night, attend the weekly team call. There is no fixed length. Catch up, do the integration check for that week and agree the next week (section 5.2).

---

## 2. Facts

| Item | Value |
|---|---|
| Project | Continuum: fault-tolerant distributed task scheduler and durable job execution engine |
| Module | SCS2314 Middleware Architecture, group assignment |
| Deadline | Friday 15 January 2027. Plan to submit on Thursday 14 January. Friday 15 January is buffer only. |
| Time per member | 8–9 hours per week, about 1–1.5 hours per day. Increase to 10–12 hours in a week if the work needs it. |
| Team budget | About 180–200 person-hours in total |
| Holidays | 25 December and 1 January are light days (30–45 minutes). They are not days off. |
| Marks | 40% group, 60% individual. Each member must explain their own mechanism in the viva without help. |
| Stack | Java 21, Maven, Spring Boot (REST), grpc-java and Protocol Buffers, SQLite per node, Docker Compose, React + TypeScript + Vite |

### 2.1 Roles

| Member | Role | Main work |
|---|---|---|
| Mansandi | Time & Ordering | Lamport clocks, causal job events, clock abstraction, clock-skew test, load generator, history checker, measurements |
| Tharusha | Consensus | Raft election, terms, votes, log agreement, commit rule, leader heartbeats |
| Thisuni | Fault Tolerance | Worker heartbeats and leases, failure detection, job reassignment, client failover, restart catch-up, fault injection |
| Ashen | Replication & Consistency | Durable log and Raft metadata storage, deterministic job state machine, deduplication, fencing, strong reads |

### 2.2 Review pairs

| Author | Reviewer | Reason |
|---|---|---|
| Tharusha | Ashen | Raft and storage share the `LogStore` contract |
| Ashen | Tharusha | Same reason |
| Thisuni | Mansandi | Fault scripts and measurements use the same test runs |
| Mansandi | Thisuni | Same reason |

---

## 3. Approved decisions (architecture review, 11 December 2026)

### 3.1 What we keep

| Item | Decision |
|---|---|
| Custom Raft, 5 scheduler nodes, 3 workers | Keep. This is the core of the project. Start with 3 nodes. Move to 5 nodes in week 3. |
| Spring Boot for REST, plain Java for algorithms | Keep. Do not put Spring annotations in `core`. |
| SQLite per node | Keep. Never use a shared database. |
| Rich React dashboard | Keep. Use Tailwind, Recharts, React Flow and Server-Sent Events (SSE). Build it with AI assistance. |
| Fault Lab panel in the dashboard | Keep. The buttons call the scheduler admin fault endpoints. |
| Micrometer + Prometheus + Grafana | Keep. Add them in week 4 after the core works. |
| GitHub Actions | Keep. One workflow: backend build and tests, frontend build. |

### 3.2 What we change

| Old plan | New plan | Reason |
|---|---|---|
| Testcontainers for integration tests | In-JVM `LocalCluster` test harness (3–5 nodes on localhost ports). Use Docker only for demo and fault scripts. | Faster tests. Less to learn. |
| Toxiproxy | Our own gRPC `FaultFilter` interceptor (drop or delay calls to selected peers) and `docker network disconnect` | More original work. Fewer tools to learn. |
| k6 load test | Our own Java `LoadGenerator` in a new `client` module | The assignment requires clients that record timestamps, successes, errors and values. k6 does not record them in our format. |
| Raft heartbeats owned by Fault Tolerance | Raft heartbeats (AppendEntries) belong to Consensus. Fault Tolerance owns worker heartbeats and leases. | No overlap. |
| "Log replication" owned by two people | Split it (see section 4). | No overlap. |
| Late integration (day 22) | Integrate at every Saturday night call | Integration bugs appear early. |

### 3.3 Code changes already done (11 December 2026)

Only starter configuration was added. No project logic or contracts were written.

1. Parent `pom.xml`: added the gRPC BOM (`grpc.version` 1.86.0). Spring Boot manages the `protobuf-java` version.
2. `protocol` module: added `grpc-protobuf`, `grpc-stub`, `grpc-netty-shaded` and `protobuf-maven-plugin`. The plugin compiles all `.proto` files in `protocol/src/main/proto` into Java classes and gRPC stubs. `failOnMissingSources=false` lets the build pass while the folder is empty.
3. `worker` module: now depends on `protocol` only. A worker is a client of the cluster, not a scheduler node.
4. `.gitignore`: removed the line `.docs/*`. It matched no files.
5. Result: `./mvnw clean install` passes. The team writes the first `.proto` files on Sunday 13 December.

---

## 4. Ownership boundaries and contracts

### 4.1 Who owns which code

| Code | Owner | Package or path |
|---|---|---|
| `RaftNode` (roles, election timer, RequestVote, AppendEntries send and receive, nextIndex/matchIndex, commitIndex, leader no-op) | Tharusha | `core.consensus` |
| `raft.proto` | Tharusha | `protocol/src/main/proto/continuum/v1` |
| `LogStore`, `SqliteLogStore`, `InMemoryLogStore` | Ashen | `core.replication` |
| `PersistentStateStore` (currentTerm, votedFor) | Ashen | `core.replication` |
| `Command` encoding, `JobStateMachine`, `ApplyLoop`, deduplication, fencing, read barrier | Ashen | `core.replication` |
| `TimeSource` (monotonic time and wall time with offset), `LamportClock`, `JobEvent`, `EventLog` | Mansandi | `core.ordering` |
| `FaultFilter` interceptor, admin fault endpoints, `LeaseManager` (worker lease expiry), worker app | Thisuni | `core.fault`, `scheduler`, `worker` |
| `worker.proto` | Thisuni (Ashen reviews) | `protocol/src/main/proto/continuum/v1` |
| `ContinuumClient` failover logic (leader discovery, retry with the same request ID) | Thisuni | `client` |
| `LoadGenerator`, `HistoryRecorder`, `HistoryChecker` | Mansandi | `client` |
| `LocalCluster` test harness | Thisuni | `integration-tests` |
| REST controllers, Dockerfiles, `compose.yaml`, dashboard | Shared (lead named in daily table) | `scheduler`, `infrastructure`, `frontend` |

Rule: do not change code that another member owns without that member's review.

### 4.2 Interfaces to agree in week 0–1

Write these in `core.common` or the owner's package. Freeze them on Monday 14 December.

```java
// Ashen implements. Tharusha calls.
interface LogStore {
    void append(List<LogEntry> entries);      // durable before return
    void truncateFrom(long index);            // delete index and all later entries
    Optional<LogEntry> entryAt(long index);
    long lastIndex();
    long lastTerm();
    long termAt(long index);
}

// Ashen implements. Tharusha calls before each RPC reply.
interface PersistentStateStore {
    long currentTerm();
    Optional<String> votedFor();
    void save(long term, Optional<String> votedFor);  // atomic and durable
}

// Tharusha implements. Ashen, Thisuni and REST controllers call.
interface ConsensusModule {
    CompletableFuture<Long> propose(byte[] command);  // fails if not leader
    boolean isLeader();
    Optional<String> leaderId();
    long currentTerm();
    long commitIndex();
}

// Ashen implements. ApplyLoop calls it for each committed entry, in log order.
interface StateMachine {
    ApplyResult apply(long index, Command command);
    long lastApplied();
}

// Mansandi implements. Everyone uses it. Never call System.currentTimeMillis() directly.
interface TimeSource {
    long monotonicNanos();  // for timeouts
    long wallMillis();      // for logs and commands; includes the injected offset
}
```

### 4.3 Commands and job states

| Command | Effect | Who proposes it |
|---|---|---|
| `NOOP` | Commits the first entry of a new term | Raft leader, after election |
| `SUBMIT_JOB(requestId, jobId, type, payload, submittedAtMillis)` | New job in `QUEUED` | REST controller on the leader |
| `CLAIM_JOB(jobId, workerId, leaseMillis)` | `QUEUED` → `RUNNING`. Fencing token = attempt number + 1. | Leader, on a worker claim |
| `COMPLETE_JOB(jobId, token, result)` | `RUNNING` → `COMPLETED` if the token is current. A stale token is rejected. | Leader, on a worker result |
| `FAIL_JOB(jobId, token, reason)` | Back to `QUEUED`, or `FAILED` after the maximum number of attempts | Leader, on a worker failure |
| `EXPIRE_CLAIM(jobId, token, nowMillis)` | `RUNNING` → `QUEUED` if the token is still current | `LeaseManager` on the leader |
| `CANCEL_JOB(requestId, jobId)` | → `CANCELLED` | REST controller |
| `READ_BARRIER(requestId)` | No state change. A strong read waits until this entry is applied. | REST controller |

Rules:
- The state machine must not read the clock, random values or the network. Put every time value into the command.
- Worker lease renewal is soft state on the leader. Only `EXPIRE_CLAIM` goes through Raft. A new leader gives every `RUNNING` job one new full lease period.
- The same `requestId` with the same payload returns the saved result. The same `requestId` with a different payload is rejected.
- Demo tasks are deterministic: `hash` (SHA-256 of the payload after N ms), `prime-count(n)`, `flaky(k)` (fails k times, then succeeds).

---

## 5. Milestones

| Date | Milestone | Check |
|---|---|---|
| Sun 13 Dec | M0: contracts drafted | `docs/contracts.md` exists. The draft proto files compile. The team reviews them on Mon 14 Dec. |
| Sat 19 Dec | M1: election | 3 nodes in `LocalCluster` elect exactly one leader. When the leader stops, a new leader is elected. |
| Sat 26 Dec | M2: replication and jobs | A job submitted through REST is replicated, committed and applied on 3 local processes. A worker claims and completes it. |
| Sat 2 Jan | M3: full MVP on Docker | 5 schedulers + 3 workers start with one command. Restart recovery, fencing, deduplication, client failover and lease expiry work. |
| Sat 9 Jan | M4: evaluated | All 5 fault scenarios have measured results (CSV files and charts). The dashboard works. The report draft is complete. Feature freeze. |
| Thu 14 Jan | M5: submitted | ZIP (README + report PDF) is submitted. The video is uploaded. |

### 5.1 Decision checkpoint: Saturday 26 December

- If M2 passes: continue with the plan.
- If Raft is not reliable: everyone helps Tharusha and Ashen for 3 days. Delay the dashboard and Prometheus. Do not cut the fault scenarios.
- If worker execution is late: keep the replicated state machine. Use one worker type only.
- Never add new features when the week goal is not complete.

### 5.2 Weekly team calls: Saturday night

- One call each Saturday night. There is no fixed length. Stop when the agenda is done.
- Do your normal task for Saturday during the day. The call comes after it.
- Each member says what is done, what is next and what blocks them. Then the team does the check for that week.
- On the Sunday after the call, fix the blockers that the call found.

| Date | Call agenda |
|---|---|
| Sat 12 Dec | Kickoff. Go through section 4. Assign the proto and interface drafts. Create `docs/contracts.md`. |
| Sat 19 Dec | M1 check: run the election test. Stop the leader. Check that a new leader is elected. |
| Sat 26 Dec | M2 check and decision checkpoint (section 5.1): submit → replicate → claim → complete on 3 processes. Stop the leader during writes. Check that no committed job is lost. |
| Sat 2 Jan | M3 check: one-command start of 5 schedulers + 3 workers. Show recovery, fencing and failover. Agree the report outline. |
| Sat 9 Jan | M4 check: rehearse the full 15-minute demo. Feature freeze starts after this call. |

---

## 6. Daily routine and Git rules

1. Pull `main` before you start.
2. Work on a branch: `feat/<area>-<short-name>` (example: `feat/raft-election`).
3. Commit small changes with your own Git identity. Message format: `feat(raft): add vote restriction`.
4. Stage files by exact path: `git add -- path/one path/two`. Do not use `git add .`.
5. Do not stage `AGENTS.md`, `CLAUDE.md` or the ChatGPT export in `docs/`.
6. Open a pull request. Your review pair reviews it. Merge after one approval and a green build.
7. Do not force-push to `main`. Do not rewrite another member's commits.
8. Each behaviour change gets a unit test. Do not use `Thread.sleep` to wait for results in tests. Poll with a timeout.
9. If you use AI to write code, read it and run it. You must explain each line of your own mechanism in the viva.

---

## 7. Daily plan

Legend: **Team** = everyone does it. Times are approximate.

### Week 0 — Start (Fri 11 Dec – Sun 13 Dec)

Goal: learn the basics. Draft the contracts.

| Date | Team | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|---|
| Fri 11 Dec | Read this plan. Install JDK 21, Docker Desktop and Node 24. Clone the repository. Run `./mvnw clean install`. | Read the Lamport 1978 paper "Time, Clocks, and the Ordering of Events", sections 1–3. | Read the Raft paper, sections 5.1–5.2. Do the interactive guide at thesecretlivesofdata.com/raft. | Read Raft paper section 5.2 (timeouts). Read DDIA chapter 8, "Unreliable networks" and "Timeouts". | Read Raft paper sections 5.3–5.4. Read DDIA chapter 5, "Implementation of replication logs". |
| Sat 12 Dec | **Team call (Saturday night):** kickoff. See section 5.2. | Write `LamportClock` (`tick`, `onSend`, `onReceive`) and unit tests. | Study Raft Figure 2 line by line. Write notes for Follower, Candidate and Leader rules. | Do the grpc-java "Basics" tutorial. Run one client and one server. | Learn SQLite JDBC. Write a scratch test that inserts and reads rows from a `log(idx, term, data)` table. |
| Sun 13 Dec | Write the drafts assigned at the call. Put them in `docs/contracts.md`. | Draft `TimeSource`, `JobEvent` and the event log format (JSON lines). | Draft `raft.proto` (RequestVote, AppendEntries). Draft `ConsensusModule`. | Draft `worker.proto` (Heartbeat, ClaimJob, CompleteJob, FailJob). List the admin fault endpoints. | Draft `LogStore`, `PersistentStateStore`, `StateMachine` and the command list. |

### Week 1 — Contracts, networking, election (Mon 14 Dec – Sun 20 Dec)

Goal: freeze the contracts. Nodes talk over gRPC. Leader election works.

| Date | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|
| Mon 14 Dec | **Team:** review the contract pull requests. Freeze contract v1 today. Merge `TimeSource` (`SystemTimeSource`, `OffsetTimeSource`) and `LamportClock`. | Merge `raft.proto`. Write `NodeConfig` (node ID, peers, ports, data directory from environment variables). | Merge `worker.proto`. | Merge the `core.replication` interfaces and the `Command` proto message. |
| Tue 15 Dec | Write `JobEvent` and `EventLog` (append-only JSON-lines file per node). Add tests. | Start the gRPC `RaftService` server and `PeerClient`. Make nodes call `Ping` on each other. | Write the `FaultFilter` gRPC client interceptor skeleton. It drops calls to blocked peers. | Write `SqliteLogStore`: `append`, `entryAt`, `lastIndex`, `lastTerm`. Add tests. |
| Wed 16 Dec | Send the Lamport timestamp in gRPC metadata. Write client and server interceptors. Tharusha reviews. | Write the roles and a randomized election timeout. Use `TimeSource.monotonicNanos()`. | Write the worker skeleton: config (worker ID, scheduler addresses) and the main loop. | Write `truncateFrom` and `termAt`. Test conflict truncation. |
| Thu 17 Dec | Write tests: Lamport values only increase, and receive = max(local, remote) + 1. | Write the `RequestVote` handler: term rules and the up-to-date log check. Persist the vote before the reply. | Add the admin endpoint `POST /admin/faults/partition {blockedPeers}`. It controls `FaultFilter`. | Write `SqlitePersistentStateStore` (term, votedFor). Use `synchronous=FULL`. Add tests. |
| Fri 18 Dec | Write the GitHub Actions workflow: `./mvnw verify` and `npm ci && npm run build`. | Write the candidate flow: start an election, count votes, become leader, send empty AppendEntries heartbeats. | Write the `LocalCluster` harness in `integration-tests`. It starts N nodes on free ports in one JVM. | Write `InMemoryLogStore` for the tests of other members. Review the vote persistence order in Tharusha's code. |
| Sat 19 Dec | **Team call tonight (M1).** Design the history CSV: clientId, requestId, operation, startMillis, endMillis, status, value, nodeId. | Write the AppendEntries handler, heartbeat part: update the term, reset the timer, store leaderId. | Write the `LocalCluster` test: 3 nodes elect exactly one leader. | Start `JobStateMachine`: the job model, the states and the `SUBMIT_JOB` apply. Add unit tests. |
| Sun 20 Dec | Fix the blockers from the Saturday call. | Fix election bugs from the call. | Help Tharusha with failing election tests. | Review the Raft code for storage calls. |

### Week 2 — Replication, state machine, worker flow (Mon 21 Dec – Sun 27 Dec)

Goal: commit entries by majority. Apply jobs. A worker runs a job end to end.

| Date | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|
| Mon 21 Dec | Create the `client` module with Thisuni. Write `LoadGenerator`: N concurrent clients on virtual threads. Record the history CSV. | Write the leader state: `nextIndex` and `matchIndex`. Send AppendEntries with entries. | Create the `client` module skeleton. Write `ContinuumClient`: try each node and follow the `NOT_LEADER` leader hint. | Write `Command` encode and decode. Apply `SUBMIT_JOB` with the deduplication table (requestId → payload hash and result). |
| Tue 22 Dec | Write `HistoryChecker` v1: count successes and errors. Calculate p50, p95 and p99 latency. | Write the follower side: log-matching check, conflict truncation and append (through `LogStore`). | Write the lease design in `docs/contracts.md` (section 4.3 rules). Get Ashen's approval. | Write the deduplication rules: same ID and same payload returns the saved result; same ID and a different payload is rejected. Add tests. |
| Wed 23 Dec | Write a `JobEvent` (Lamport value + log index) for each applied command. Hook it into `ApplyLoop` with Ashen. | Advance `commitIndex`: majority `matchIndex` and entry term = current term. Append `NOOP` after election. | Write the `ClaimJob` gRPC handler on the leader. It proposes `CLAIM_JOB`. Use a fake state machine first. | Write `ApplyLoop`: apply entries from `lastApplied + 1` to `commitIndex` in order. Complete the waiting futures. |
| Thu 24 Dec | Write `POST /api/v1/jobs` and `GET /api/v1/jobs/{id}` in `scheduler`. Ashen reviews. | Test: replicate 100 entries on a 3-node `LocalCluster`. A lagging follower catches up. | Make the worker run the demo tasks (`hash`, `prime-count`, `flaky`). | Apply `CLAIM_JOB`: fencing token = attempt + 1. `QUEUED` → `RUNNING`. Add tests. |
| Fri 25 Dec (light) | Read: Lamport clocks versus vector clocks (for viva questions). | See section 7.1. | Read Raft section 8 (client interaction). | Read Martin Kleppmann, "How to do distributed locking" (fencing tokens). |
| Sat 26 Dec | **Team call tonight (M2 and decision checkpoint).** Write `scripts/run-local-3.ps1` and `scripts/run-local-3.sh`. They start 3 scheduler processes. Submit jobs with `LoadGenerator`. | See section 7.1. | Make the worker send `CompleteJob(jobId, token, result)`. Handle the stale-token rejection. | Apply `COMPLETE_JOB` and `FAIL_JOB` with the fencing check. Reject a stale token. |
| Sun 27 Dec | Fix the blockers from the Saturday call. Apply the section 5.1 decision. | See section 7.1. | Fix worker flow bugs. | Fix state machine bugs. |

### Week 3 — Durability, recovery, Docker, dashboard start (Mon 28 Dec – Sun 3 Jan)

Goal: full MVP on 5 nodes in Docker.

| Date | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|
| Mon 28 Dec | Write the Dockerfiles for scheduler and worker (multi-stage build). Make the worker jar runnable. | See section 7.1. | Write `LeaseManager`: the leader finds expired `RUNNING` jobs and proposes `EXPIRE_CLAIM`. | Restart recovery: save the job state and `lastApplied` in the same SQLite transaction. Test that a restart does not apply an entry two times. |
| Tue 29 Dec | Write `compose.yaml`: 5 schedulers, 3 workers, one volume per node, node IDs and peers from environment variables. | See section 7.1. | Make `ContinuumClient` retry with the same requestId on timeout or `NOT_LEADER`. Use bounded backoff. | Write strong reads with `READ_BARRIER`. Label local reads with `?consistency=stale`. |
| Wed 30 Dec | Write clock skew: `CLOCK_OFFSET_MS` env variable and `POST /admin/faults/clock-offset`. The event log shows wall time and the Lamport value. | See section 7.1. | Write the fault scripts in `scripts/fault/`: kill-leader, pause-node, partition, heal (Docker commands). | Write `CANCEL_JOB` and the retry policy (maximum attempts → `FAILED`). |
| Thu 31 Dec | Write the SSE endpoint `/api/v1/events/stream` (job events and node status). | See section 7.1. | Test: kill a worker during a job. Check expiry, reassignment and one committed result. | Write the job list API and the job history API (events per job). |
| Fri 1 Jan (light) | **Team:** run the full Compose stack one time. Each member starts `docs/viva/<name>.md`: one page that explains their mechanism. | — | — | — |
| Sat 2 Jan | **Team call tonight (M3).** Dashboard (lead): cluster topology with React Flow, node cards and the event timeline. | See section 7.1. | Dashboard: Fault Lab panel. The buttons call the admin fault endpoints. | Test concurrent conflicting requests: 2 workers claim the same job, and one requestId is sent again. |
| Sun 3 Jan | Write the report outline agreed at the call in `docs/report/outline.md`. Fix bugs. | See section 7.1. | Fix bugs. | Fix bugs. |

### Week 4 — Evaluate and measure (Mon 4 Jan – Sun 10 Jan)

Goal: measured results for all 5 required scenarios. Dashboard done. Report draft.

| Date | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|
| Mon 4 Jan | Scenario 3, clock skew: ±5 s and ±10 s offsets. Count ordering errors by wall time and by Lamport value. | See section 7.1. | Scenario 2, partition: majority and minority sides, then heal. Count accepted and rejected writes on each side. | Scenario 5, concurrent conflicts: duplicate requestIds, competing claims, stale results. Count duplicates. |
| Tue 5 Jan | Write `HistoryChecker` v2: each acknowledged job exists and has exactly one committed result. | See section 7.1. | Scenario 4, restarted node catch-up. Measure the recovery time for 3 log sizes. | Run scenario 5 five times. Save the CSV files. |
| Wed 6 Jan | Show throughput and latency charts in the dashboard (Recharts). | See section 7.1. | Add Prometheus and Grafana to Compose. Make one Grafana dashboard. | Add the commit latency and apply latency metrics. |
| Thu 7 Jan | Measure the Lamport overhead (with and without metadata). | See section 7.1. | Repeat scenarios 2 and 4. Fix bugs. | Measure 3-node versus 5-node latency and throughput. |
| Fri 8 Jan | Write your individual report section: design, algorithm, failure handling, results, limits. | See section 7.1. | Write your individual report section. | Write your individual report section. |
| Sat 9 Jan | **Team call tonight (M4 demo rehearsal).** Polish the dashboard. | See section 7.1. | Write the README: one-command start and fault commands. Test them on a teammate's machine. | Write the consistency guarantees and limits section (at-least-once execution, exactly-once committed results). |
| Sun 10 Jan | Feature freeze. Fix bugs from the rehearsal only. | See section 7.1. | Fix bugs only. | Fix bugs only. |

### Week 5 — Deliver (Mon 11 Jan – Fri 15 Jan)

Goal: submit a complete package on Thursday 14 January.

| Date | Mansandi | Tharusha | Thisuni | Ashen |
|---|---|---|---|---|
| Mon 11 Jan | **Team:** merge the report sections. Add the charts from `docs/results/`. Write the video script (about 3 minutes per member, plus group intro and outro). | Same as Team. | Same as Team. | Same as Team. |
| Tue 12 Jan | Record your video part: clock skew and ordering demo. | Record your video part: leader failure and election. | Record your video part: worker crash, partition, restart. | Record your video part: deduplication, fencing, strong reads. |
| Wed 13 Jan | Edit the video (maximum 15 minutes). Upload it as unlisted. | Export the report PDF. Check the group and individual sections. | Write the README: names, index numbers, emails, roles, repository link, video link. | Check that the latest `main` builds and starts from a clean clone. |
| Thu 14 Jan | **Team:** make the ZIP (README + report PDF). Check the checklist in section 9. Submit. | Same as Team. | Same as Team. | Same as Team. |
| Fri 15 Jan | Buffer only. Viva practice: explain your mechanism without notes. | Same. | Same. | Same. |

### 7.1 Tharusha: revised schedule (25 December 2026)

Status: approved by Tharusha on 25 December, updated on 26 and 29 December. The team must still agree it at the call on Saturday 26 December.

The Consensus work did not start in weeks 0 to 2. This table replaces the Tharusha column from 25 December to 10 January. No work was done on 25 December, so its hours moved to 27, 28 and 29 December. A laptop problem then stopped the work from 27 to 28 December. Those hours moved to 29, 30 and 31 December, so M1 moved by one day. The evening block on 29 December was not done, so its work moved to 30 and 31 December. The other milestone dates did not change. Total: 41 hours. The plan for 11 to 14 January does not change.

| Date | Hours | Time | Task |
|---|---|---|---|
| Fri 25 Dec | 0 | — | No work done |
| Sat 26 Dec | 2 | 16:30–18:30 | Draft `raft.proto` (RequestVote, AppendEntries) and `ConsensusModule` |
| Sun 27 Dec | 1 | Morning | `NodeConfig`, `Peer`, start of `RaftGrpcService` |
| Mon 28 Dec | 0 | — | No work done (laptop problem) |
| Tue 29 Dec | 2 | 12:00–14:00 | `RaftGrpcService`, `PeerClient` and `RaftServer` written |
| Wed 30 Dec | 8 | 08:30–12:30, 13:30–17:30 | Startup code; nodes call each other (0.5 h). Node roles, term rules, randomized election timer (2 h). `RequestVote` handler (1.5 h). Candidate flow, vote counting (1 h). Heartbeats; test: 3 nodes elect one leader, stop it, a new one is elected (3 h) |
| Thu 31 Dec | 6 | 08:00–12:00, 13:00–15:00 | Leader side: `nextIndex`, `matchIndex`, send entries (3 h). Follower side: log matching, truncate conflicts, append (3 h) |
| Fri 1 Jan | 2 | 10:00–12:00 | Fix election and replication bugs |
| Sat 2 Jan | 3 | 08:30–11:30 | `commitIndex`, `NOOP`, replicate 100 entries on 3 nodes |
| Sun 3 Jan | 3 | 08:00–11:00 | Connect `RaftNode` to Spring; `/api/v1/cluster/status` |
| Mon 4 Jan | 3 | 08:00–11:00 | Restart test: a node keeps its term and vote. Edge cases: split vote, old leader steps down, minority cannot commit |
| Tue 5 Jan | 3 | 08:00–11:00 | Follower catch-up; kill the leader 20 times, record failover times |
| Wed 6 Jan | 0 | — | No Raft work |
| Thu 7 Jan | 0 | — | No Raft work |
| Fri 8 Jan | 3 | 08:00–11:00 | Scenario 1: five leader-failure runs, save CSV files; Raft metrics |
| Sat 9 Jan | 3 | 08:00–11:00 | Individual report section |
| Sun 10 Jan | 2 | 08:00–10:00 | Group architecture section; viva page |

Effect on the milestones (the team must agree):

| Milestone | Old date | Raft part ready |
|---|---|---|
| M1: election | Sat 19 Dec | Wed 30 Dec |
| M2: replication | Sat 26 Dec | Sat 2 Jan |
| M3: Raft in the scheduler app | Sat 2 Jan | Sun 3 Jan |
| M4: scenario 1 measured | Sat 9 Jan | Fri 8 Jan |

Needed from others:
- Ashen: `LogStore` and `PersistentStateStore` interfaces by Sun 27 December. Until then, Tharusha uses a simple in-memory list in tests.
- Thisuni: `LocalCluster` by Tue 29 December. Until then, Tharusha starts 3 nodes in one test.

---

## 8. Fault scenarios and metrics

| # | Scenario | Owner | How to make the fault | Measure |
|---|---|---|---|---|
| 1 | Leader failure during writes | Tharusha | `scripts/fault/kill-leader` while `LoadGenerator` runs | Failover time (ms), unavailable window, committed jobs lost (target 0) |
| 2 | Majority/minority partition and heal | Thisuni | `FaultFilter` or `docker network disconnect` (3 / 2 split) | Writes accepted per side (minority target 0), time to converge after heal |
| 3 | Clock skew | Mansandi | `CLOCK_OFFSET_MS` = ±5000 and ±10000 | Ordering errors by wall time versus Lamport (Lamport target 0) |
| 4 | Restarted node catch-up | Thisuni | Stop a follower, write N jobs, start it again | Catch-up time for 3 log sizes, state equal on all nodes |
| 5 | Concurrent conflicting requests | Ashen | Duplicate requestIds, two workers claim one job, stale-token results | Duplicate committed results (target 0), rejected stale results |

Rules:
- Run each scenario at least 5 times. Report the median and the worst value.
- Write the test environment: CPU, RAM, OS, Docker version, node count.
- Targets are goals. Report the measured values, also when they miss the target.

---

## 9. Submission checklist

- [ ] Source code, setup scripts and fault scripts are in Git.
- [ ] `docker compose up` starts the full system with one command.
- [ ] Node-state logs and the dashboard work.
- [ ] Fault injection works on demand (scripts and Fault Lab).
- [ ] The 5 scenarios have measured results in `docs/results/`.
- [ ] Report PDF: group section and 4 individual sections.
- [ ] Video: 15 minutes or less, unlisted or public. Each member presents their role.
- [ ] README: names, index numbers, emails, roles, repository link, video link.
- [ ] ZIP contains the README and the report PDF.
- [ ] Each member can explain their mechanism without notes.
- [ ] Git history shows authentic commits from each member.

---

## 10. Risks

| Risk | Sign | Action |
|---|---|---|
| Raft is late | M1 or M2 fails | Apply section 5.1. Pair Ashen with Tharusha. |
| Integration bugs | Saturday call checks fail | Fix them before new work. Use `LocalCluster` tests to reproduce them. |
| Flaky tests | Tests pass and fail at random | Remove `sleep`. Poll with a timeout. Inject `TimeSource`. |
| A member is unavailable | No daily update for 2 days | The review pair takes the urgent tasks. Tell the team. |
| Windows/Linux differences | Scripts fail on one OS | Keep both `.ps1` and `.sh` scripts, or run the scripts inside Docker. |
| Scope growth | New feature ideas in week 4 | Write them in `docs/future-work.md`. Do not build them. |

### 10.1 Stretch work (only after M4)

- Job dependencies (DAG) with causal ordering — Mansandi.
- Delayed jobs — Ashen.
- Log snapshots — Tharusha and Ashen.
- Network delay injection in `FaultFilter` — Thisuni.

---

## 11. Learning resources

| Member | Resource |
|---|---|
| All | Raft paper "In Search of an Understandable Consensus Algorithm" (raft.github.io); DDIA chapters 5, 8 and 9 |
| Mansandi | Lamport 1978 paper; DDIA chapter 8 "Unreliable clocks" |
| Tharusha | Raft paper Figure 2; MIT 6.5840 Lab 3 guide; "Students' Guide to Raft" (thesquareplanet.com) |
| Thisuni | grpc-java examples; Docker networking docs; Raft section 8 (clients) |
| Ashen | Raft sections 5.3–5.4 and 8; Kleppmann "How to do distributed locking"; SQLite WAL and `synchronous` docs |

---

## 12. Glossary

| Term | Meaning in this plan |
|---|---|
| Node | One scheduler process |
| Worker | One process that runs jobs |
| Leader | The node that accepts writes in the current term |
| Commit | An entry is stored on a majority and is from the current term (or before it) |
| Apply | The state machine runs a committed entry |
| Fencing token | The attempt number of a job claim. Results with an old token are rejected. |
| Lease | The time a worker may hold a job before the leader takes it back |
| Strong read | A read that waits for a committed `READ_BARRIER` entry |
