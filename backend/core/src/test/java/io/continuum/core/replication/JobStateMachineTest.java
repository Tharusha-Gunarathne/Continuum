package io.continuum.core.replication;

import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.CancelJob;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.CompleteJob;
import io.continuum.protocol.v1.ExpireClaim;
import io.continuum.protocol.v1.FailJob;
import io.continuum.protocol.v1.Noop;
import io.continuum.protocol.v1.SubmitJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JobStateMachineTest {

    @TempDir
    Path directory;
    private JobStateMachine machine;

    @BeforeEach
    void open() {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
    }

    @AfterEach
    void close() {
        machine.close();
    }

    private ApplyResult apply(Command command) {
        return machine.apply(machine.lastApplied() + 1, command);
    }

    private ApplyResult submit(String requestId, String jobId, String payload) {
        return apply(Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId(requestId)
                        .setJobId(jobId)
                        .setType("hash")
                        .setPayload(payload)
                        .setSubmittedAtMillis(1_000))
                .build());
    }

    private ApplyResult claim(String jobId, String workerId) {
        return apply(Command.newBuilder()
                .setClaimJob(ClaimJob.newBuilder().setJobId(jobId).setWorkerId(workerId).setLeaseMillis(5_000))
                .build());
    }

    private ApplyResult complete(String jobId, long token, String result) {
        return apply(Command.newBuilder()
                .setCompleteJob(CompleteJob.newBuilder().setJobId(jobId).setFencingToken(token).setResult(result))
                .build());
    }

    private ApplyResult fail(String jobId, long token, String reason) {
        return apply(Command.newBuilder()
                .setFailJob(FailJob.newBuilder().setJobId(jobId).setFencingToken(token).setReason(reason))
                .build());
    }

    private ApplyResult expire(String jobId, long token) {
        return apply(Command.newBuilder()
                .setExpireClaim(ExpireClaim.newBuilder().setJobId(jobId).setFencingToken(token))
                .build());
    }

    private ApplyResult cancel(String jobId) {
        return apply(Command.newBuilder()
                .setCancelJob(CancelJob.newBuilder().setRequestId("cancel-1").setJobId(jobId))
                .build());
    }

    private Job job(String jobId) {
        return machine.job(jobId).orElseThrow();
    }

    @Test
    void submittedJobIsQueued() {
        assertEquals(new ApplyResult(Status.OK, "job-1", 0), submit("request-1", "job-1", "hello"));

        assertEquals("hash", job("job-1").type());
        assertEquals("hello", job("job-1").payload());
        assertEquals(1_000, job("job-1").submittedAtMillis());
        assertEquals(JobState.QUEUED, job("job-1").state());
        assertEquals(0, job("job-1").attempt());
    }

    @Test
    void existingJobIsNotReplaced() {
        submit("request-1", "job-1", "first");
        assertEquals(Status.INVALID_STATE, submit("request-2", "job-1", "second").status());
        assertEquals("first", job("job-1").payload());
    }

    @Test
    void retriedSubmitReturnsTheFirstJob() {
        ApplyResult first = submit("request-1", "job-1", "hello");

        assertEquals(first, submit("request-1", "job-2", "hello"));
        assertEquals(Optional.empty(), machine.job("job-2"));
    }

    @Test
    void requestIdCannotBeReusedForAnotherPayload() {
        submit("request-1", "job-1", "hello");

        assertEquals(Status.REQUEST_ID_CONFLICT, submit("request-1", "job-2", "other").status());
        assertEquals("hello", job("job-1").payload());
        assertEquals(Optional.empty(), machine.job("job-2"));
    }

    @Test
    void claimStartsTheJobWithTokenOne() {
        submit("request-1", "job-1", "hello");

        assertEquals(new ApplyResult(Status.OK, "job-1", 1), claim("job-1", "worker-1"));
        assertEquals(JobState.RUNNING, job("job-1").state());
        assertEquals("worker-1", job("job-1").workerId());
        assertEquals(5_000, job("job-1").leaseMillis());
    }

    @Test
    void onlyOneWorkerCanClaimAJob() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");

        assertEquals(Status.INVALID_STATE, claim("job-1", "worker-2").status());
        assertEquals("worker-1", job("job-1").workerId());
        assertEquals(1, job("job-1").attempt());
    }

    @Test
    void unknownJobCannotBeClaimed() {
        assertEquals(Status.JOB_NOT_FOUND, claim("job-1", "worker-1").status());
    }

    @Test
    void currentTokenCompletesTheJob() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");

        assertEquals(Status.OK, complete("job-1", 1, "done").status());
        assertEquals(JobState.COMPLETED, job("job-1").state());
        assertEquals("done", job("job-1").result());
        assertEquals(Status.INVALID_STATE, claim("job-1", "worker-2").status());
    }

    @Test
    void repeatedCompleteKeepsTheFirstResult() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");
        complete("job-1", 1, "first");

        assertEquals(Status.OK, complete("job-1", 1, "second").status());
        assertEquals("first", job("job-1").result());
    }

    @Test
    void failedJobCanBeClaimedAgainWithTheNextToken() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");

        assertEquals(Status.OK, fail("job-1", 1, "broken").status());
        assertEquals(JobState.QUEUED, job("job-1").state());
        assertEquals("broken", job("job-1").failureReason());
        assertEquals(new ApplyResult(Status.OK, "job-1", 2), claim("job-1", "worker-2"));
    }

    @Test
    void slowWorkerCannotChangeTheJobAfterItsLeaseExpired() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");
        assertEquals(Status.OK, expire("job-1", 1).status());

        assertEquals(Status.STALE_TOKEN, complete("job-1", 1, "late").status());
        assertEquals(JobState.QUEUED, job("job-1").state());

        claim("job-1", "worker-2");
        assertEquals(new ApplyResult(Status.STALE_TOKEN, "job-1", 2), complete("job-1", 1, "late"));
        assertEquals(Status.STALE_TOKEN, fail("job-1", 1, "late").status());
        assertEquals(Status.STALE_TOKEN, expire("job-1", 1).status());

        assertEquals(Status.OK, complete("job-1", 2, "good").status());
        assertEquals("good", job("job-1").result());
        assertEquals(Status.STALE_TOKEN, complete("job-1", 1, "late").status());
        assertEquals("good", job("job-1").result());
    }

    @Test
    void unknownJobCannotBeCompleted() {
        assertEquals(Status.JOB_NOT_FOUND, complete("job-1", 1, "done").status());
    }

    @Test
    void jobFailsAfterTheLastFailure() {
        submit("request-1", "job-1", "hello");
        for (int token = 1; token < JobStateMachine.MAX_FAILURES; token++) {
            claim("job-1", "worker-1");
            fail("job-1", token, "broken");
            assertEquals(JobState.QUEUED, job("job-1").state());
        }
        claim("job-1", "worker-1");

        assertEquals(Status.OK, fail("job-1", JobStateMachine.MAX_FAILURES, "last").status());
        assertEquals(JobState.FAILED, job("job-1").state());
        assertEquals("last", job("job-1").failureReason());
        assertEquals(Status.INVALID_STATE, claim("job-1", "worker-2").status());
    }

    @Test
    void jobFailsAfterTheLastExpiredLease() {
        submit("request-1", "job-1", "hello");
        for (int token = 1; token < JobStateMachine.MAX_EXPIRED_LEASES; token++) {
            claim("job-1", "worker-1");
            expire("job-1", token);
            assertEquals(JobState.QUEUED, job("job-1").state());
        }
        claim("job-1", "worker-1");

        assertEquals(Status.OK, expire("job-1", JobStateMachine.MAX_EXPIRED_LEASES).status());
        assertEquals(JobState.FAILED, job("job-1").state());
        assertEquals("lease expired", job("job-1").failureReason());
        assertEquals(Status.STALE_TOKEN, complete("job-1", JobStateMachine.MAX_EXPIRED_LEASES, "late").status());
    }

    @Test
    void expiredLeasesAndFailuresAreCountedSeparately() {
        submit("request-1", "job-1", "hello");
        for (int token = 1; token <= 4; token++) {
            claim("job-1", "worker-1");
            expire("job-1", token);
        }
        claim("job-1", "worker-1");
        fail("job-1", 5, "first");
        assertEquals(JobState.QUEUED, job("job-1").state());
        claim("job-1", "worker-1");
        fail("job-1", 6, "second");

        assertEquals(JobState.QUEUED, job("job-1").state());
        assertEquals(4, job("job-1").expiredLeases());
        assertEquals(2, job("job-1").failures());

        assertEquals(7, claim("job-1", "worker-1").fencingToken());
        fail("job-1", 7, "third");
        assertEquals(JobState.FAILED, job("job-1").state());
    }

    @Test
    void rejectedCommandsAreNotCounted() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");
        expire("job-1", 1);
        claim("job-1", "worker-2");
        fail("job-1", 1, "late");
        expire("job-1", 1);

        assertEquals(0, job("job-1").failures());
        assertEquals(1, job("job-1").expiredLeases());
    }

    @Test
    void queuedJobCanBeCancelled() {
        submit("request-1", "job-1", "hello");

        assertEquals(Status.OK, cancel("job-1").status());
        assertEquals(JobState.CANCELLED, job("job-1").state());
        assertEquals(Status.INVALID_STATE, claim("job-1", "worker-1").status());
        assertEquals(Status.OK, cancel("job-1").status());
    }

    @Test
    void workerCannotCompleteACancelledJob() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");

        assertEquals(new ApplyResult(Status.OK, "job-1", 0), cancel("job-1"));
        assertEquals(Status.STALE_TOKEN, complete("job-1", 1, "late").status());
        assertEquals(JobState.CANCELLED, job("job-1").state());
    }

    @Test
    void finishedJobCannotBeCancelled() {
        submit("request-1", "job-1", "hello");
        claim("job-1", "worker-1");
        complete("job-1", 1, "done");

        assertEquals(Status.INVALID_STATE, cancel("job-1").status());
        assertEquals("done", job("job-1").result());
        assertEquals(Status.JOB_NOT_FOUND, cancel("job-2").status());
    }

    @Test
    void newestJobsComeFirst() {
        submit("request-1", "job-1", "hello");
        submit("request-2", "job-2", "hello");
        submit("request-3", "job-3", "hello");
        claim("job-1", "worker-1");

        assertEquals(List.of("job-3", "job-2"), machine.newestJobs(2).stream().map(Job::jobId).toList());
        assertEquals(3, machine.newestJobs(10).size());
    }

    @Test
    void oldestQueuedSkipsJobsThatAreNotQueued() {
        assertEquals(Optional.empty(), machine.oldestQueued());
        submit("request-1", "job-1", "hello");
        submit("request-2", "job-2", "hello");
        assertEquals("job-1", machine.oldestQueued().orElseThrow().jobId());

        claim("job-1", "worker-1");
        assertEquals("job-2", machine.oldestQueued().orElseThrow().jobId());

        expire("job-1", 1);
        assertEquals("job-1", machine.oldestQueued().orElseThrow().jobId());

        cancel("job-1");
        cancel("job-2");
        assertEquals(Optional.empty(), machine.oldestQueued());
    }

    @Test
    void historyShowsAcceptedAndRejectedCommands() {
        submit("request-1", "job-1", "hello");
        submit("request-2", "job-2", "hello");
        claim("job-1", "worker-1");
        expire("job-1", 1);
        claim("job-1", "worker-2");
        complete("job-1", 1, "late");
        complete("job-1", 2, "good");

        assertEquals(List.of(
                new JobHistoryEntry(1, "SUBMIT_JOB", Status.OK, JobState.QUEUED, 0, ""),
                new JobHistoryEntry(3, "CLAIM_JOB", Status.OK, JobState.RUNNING, 1, "worker-1"),
                new JobHistoryEntry(4, "EXPIRE_CLAIM", Status.OK, JobState.QUEUED, 1, ""),
                new JobHistoryEntry(5, "CLAIM_JOB", Status.OK, JobState.RUNNING, 2, "worker-2"),
                new JobHistoryEntry(6, "COMPLETE_JOB", Status.STALE_TOKEN, JobState.RUNNING, 2, "worker-2"),
                new JobHistoryEntry(7, "COMPLETE_JOB", Status.OK, JobState.COMPLETED, 2, "worker-2")),
                machine.history("job-1"));
        assertEquals(List.of(), machine.history("job-9"));
    }

    @Test
    void unknownJobIsEmpty() {
        assertEquals(Optional.empty(), machine.job("job-1"));
    }

    @Test
    void entriesMustBeAppliedInOrder() {
        Command noop = Command.newBuilder().setNoop(Noop.getDefaultInstance()).build();
        machine.apply(1, noop);

        assertThrows(IllegalArgumentException.class, () -> machine.apply(1, noop));
        assertThrows(IllegalArgumentException.class, () -> machine.apply(3, noop));
        assertEquals(1, machine.lastApplied());
    }

    @Test
    void emptyCommandIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> apply(Command.getDefaultInstance()));
        assertEquals(0, machine.lastApplied());
    }
}
