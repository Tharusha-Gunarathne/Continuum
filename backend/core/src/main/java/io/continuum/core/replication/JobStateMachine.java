package io.continuum.core.replication;

import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.CancelJob;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.CompleteJob;
import io.continuum.protocol.v1.ExpireClaim;
import io.continuum.protocol.v1.FailJob;
import io.continuum.protocol.v1.SubmitJob;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.function.UnaryOperator;

/** The durable job state of one node. After a restart it continues from the last applied entry. */
public final class JobStateMachine implements StateMachine, AutoCloseable {

    // Constants, because every node must make the same decision for the same log entry.
    static final int MAX_FAILURES = 3;
    static final int MAX_EXPIRED_LEASES = 5;

    private final JobStore store;
    // Changes only after the entry is saved.
    private long lastApplied;

    /** @param job the job after the command, or empty if the command used no job */
    private record Outcome(ApplyResult result, Optional<Job> job) {

        static Outcome of(Status status, Job job) {
            long token = job.state() == JobState.RUNNING ? job.attempt() : 0;
            return new Outcome(new ApplyResult(status, job.jobId(), token), Optional.of(job));
        }

        static Outcome withoutToken(Status status, Job job) {
            return new Outcome(new ApplyResult(status, job.jobId(), 0), Optional.of(job));
        }

        static Outcome withoutJob(Status status, String jobId) {
            return new Outcome(new ApplyResult(status, jobId, 0), Optional.empty());
        }
    }

    public JobStateMachine(Path file) {
        store = new JobStore(file);
        lastApplied = store.lastApplied();
    }

    @Override
    public synchronized ApplyResult apply(long index, Command command) {
        if (index != lastApplied + 1) {
            throw new IllegalArgumentException("expected index " + (lastApplied + 1) + " but got " + index);
        }
        Outcome outcome = switch (command.getKindCase()) {
            case NOOP, READ_BARRIER -> Outcome.withoutJob(Status.OK, "");
            case SUBMIT_JOB -> submit(command.getSubmitJob());
            case CLAIM_JOB -> claim(command.getClaimJob());
            case COMPLETE_JOB -> complete(command.getCompleteJob());
            case FAIL_JOB -> fail(command.getFailJob());
            case EXPIRE_CLAIM -> expire(command.getExpireClaim());
            case CANCEL_JOB -> cancel(command.getCancelJob());
            default -> throw new IllegalArgumentException("unsupported command " + command.getKindCase());
        };
        store.save(index, command.getKindCase().name(), outcome.result().status(), outcome.job());
        lastApplied = index;
        return outcome.result();
    }

    @Override
    public synchronized long lastApplied() {
        return lastApplied;
    }

    public synchronized Optional<Job> job(String jobId) {
        return store.byJobId(jobId);
    }

    public synchronized List<Job> newestJobs(int limit) {
        return store.newestJobs(limit);
    }

    /** The queued job that was submitted first. */
    public synchronized Optional<Job> oldestQueued() {
        return store.oldestQueued();
    }

    /** The commands that used the job, in log order. */
    public synchronized List<JobHistoryEntry> history(String jobId) {
        return store.history(jobId);
    }

    private Outcome submit(SubmitJob submit) {
        Optional<Job> saved = store.byRequestId(submit.getRequestId());
        if (saved.isPresent()) {
            Job job = saved.get();
            boolean sameRequest = job.type().equals(submit.getType()) && job.payload().equals(submit.getPayload());
            return Outcome.withoutToken(sameRequest ? Status.OK : Status.REQUEST_ID_CONFLICT, job);
        }
        return store.byJobId(submit.getJobId())
                .map(existing -> Outcome.withoutToken(Status.INVALID_STATE, existing))
                .orElseGet(() -> Outcome.withoutToken(Status.OK, Job.queued(submit)));
    }

    private Outcome claim(ClaimJob claim) {
        Optional<Job> found = store.byJobId(claim.getJobId());
        if (found.isEmpty()) {
            return Outcome.withoutJob(Status.JOB_NOT_FOUND, claim.getJobId());
        }
        Job job = found.get();
        if (job.state() != JobState.QUEUED) {
            return Outcome.of(Status.INVALID_STATE, job);
        }
        return Outcome.of(Status.OK, job.claimedBy(claim.getWorkerId(), claim.getLeaseMillis()));
    }

    private Outcome complete(CompleteJob complete) {
        Optional<Job> found = store.byJobId(complete.getJobId());
        // The worker sends the result again if the first reply was lost.
        if (found.isPresent() && found.get().state() == JobState.COMPLETED
                && found.get().attempt() == complete.getFencingToken()) {
            return Outcome.of(Status.OK, found.get());
        }
        return endClaim(complete.getJobId(), complete.getFencingToken(), job -> job.completed(complete.getResult()));
    }

    private Outcome fail(FailJob fail) {
        return endClaim(fail.getJobId(), fail.getFencingToken(), job -> job.afterFailure(fail.getReason(), MAX_FAILURES));
    }

    private Outcome expire(ExpireClaim expire) {
        return endClaim(expire.getJobId(), expire.getFencingToken(), job -> job.afterExpiredLease(MAX_EXPIRED_LEASES));
    }

    private Outcome cancel(CancelJob cancel) {
        Optional<Job> found = store.byJobId(cancel.getJobId());
        if (found.isEmpty()) {
            return Outcome.withoutJob(Status.JOB_NOT_FOUND, cancel.getJobId());
        }
        Job job = found.get();
        return switch (job.state()) {
            case QUEUED, RUNNING -> Outcome.of(Status.OK, job.cancelled());
            // The client sends the cancel again if the first reply was lost.
            case CANCELLED -> Outcome.of(Status.OK, job);
            case COMPLETED, FAILED -> Outcome.of(Status.INVALID_STATE, job);
        };
    }

    private Outcome endClaim(String jobId, long token, UnaryOperator<Job> change) {
        Optional<Job> found = store.byJobId(jobId);
        if (found.isEmpty()) {
            return Outcome.withoutJob(Status.JOB_NOT_FOUND, jobId);
        }
        Job job = found.get();
        if (job.state() != JobState.RUNNING || job.attempt() != token) {
            return Outcome.of(Status.STALE_TOKEN, job);
        }
        return Outcome.of(Status.OK, change.apply(job));
    }

    @Override
    public synchronized void close() {
        store.close();
    }
}
