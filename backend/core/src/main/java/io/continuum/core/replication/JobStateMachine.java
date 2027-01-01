package io.continuum.core.replication;

import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.CompleteJob;
import io.continuum.protocol.v1.ExpireClaim;
import io.continuum.protocol.v1.FailJob;
import io.continuum.protocol.v1.SubmitJob;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.UnaryOperator;

public final class JobStateMachine implements StateMachine {

    private final Map<String, Job> jobs = new HashMap<>();
    private final Map<String, String> jobIdByRequestId = new HashMap<>();
    private long lastApplied;

    @Override
    public synchronized ApplyResult apply(long index, Command command) {
        if (index != lastApplied + 1) {
            throw new IllegalArgumentException("expected index " + (lastApplied + 1) + " but got " + index);
        }
        ApplyResult result = switch (command.getKindCase()) {
            case NOOP, READ_BARRIER -> new ApplyResult(Status.OK, "", 0);
            case SUBMIT_JOB -> submit(command.getSubmitJob());
            case CLAIM_JOB -> claim(command.getClaimJob());
            case COMPLETE_JOB -> complete(command.getCompleteJob());
            case FAIL_JOB -> fail(command.getFailJob());
            case EXPIRE_CLAIM -> expire(command.getExpireClaim());
            default -> throw new IllegalArgumentException("unsupported command " + command.getKindCase());
        };
        lastApplied = index;
        return result;
    }

    @Override
    public synchronized long lastApplied() {
        return lastApplied;
    }

    public synchronized Optional<Job> job(String jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }

    private ApplyResult submit(SubmitJob submit) {
        String savedJobId = jobIdByRequestId.get(submit.getRequestId());
        if (savedJobId != null) {
            Job saved = jobs.get(savedJobId);
            boolean sameRequest = saved.type().equals(submit.getType()) && saved.payload().equals(submit.getPayload());
            return new ApplyResult(sameRequest ? Status.OK : Status.REQUEST_ID_CONFLICT, savedJobId, 0);
        }

        String jobId = submit.getJobId();
        if (jobs.containsKey(jobId)) {
            return new ApplyResult(Status.INVALID_STATE, jobId, 0);
        }
        jobs.put(jobId, Job.queued(submit));
        jobIdByRequestId.put(submit.getRequestId(), jobId);
        return new ApplyResult(Status.OK, jobId, 0);
    }

    private ApplyResult claim(ClaimJob claim) {
        Job job = jobs.get(claim.getJobId());
        if (job == null) {
            return new ApplyResult(Status.JOB_NOT_FOUND, claim.getJobId(), 0);
        }
        if (job.state() != JobState.QUEUED) {
            return result(Status.INVALID_STATE, job);
        }
        Job claimed = job.claimedBy(claim.getWorkerId(), claim.getLeaseMillis());
        jobs.put(job.jobId(), claimed);
        return result(Status.OK, claimed);
    }

    private ApplyResult complete(CompleteJob complete) {
        Job job = jobs.get(complete.getJobId());
        // The worker sends the result again if the first reply was lost.
        if (job != null && job.state() == JobState.COMPLETED && job.attempt() == complete.getFencingToken()) {
            return result(Status.OK, job);
        }
        return endClaim(complete.getJobId(), complete.getFencingToken(), j -> j.completed(complete.getResult()));
    }

    private ApplyResult fail(FailJob fail) {
        return endClaim(fail.getJobId(), fail.getFencingToken(), job -> job.requeued(fail.getReason()));
    }

    private ApplyResult expire(ExpireClaim expire) {
        return endClaim(expire.getJobId(), expire.getFencingToken(), job -> job.requeued("lease expired"));
    }

    private ApplyResult endClaim(String jobId, long token, UnaryOperator<Job> change) {
        Job job = jobs.get(jobId);
        if (job == null) {
            return new ApplyResult(Status.JOB_NOT_FOUND, jobId, 0);
        }
        if (job.state() != JobState.RUNNING || job.attempt() != token) {
            return result(Status.STALE_TOKEN, job);
        }
        Job changed = change.apply(job);
        jobs.put(jobId, changed);
        return result(Status.OK, changed);
    }

    private static ApplyResult result(Status status, Job job) {
        return new ApplyResult(status, job.jobId(), job.state() == JobState.RUNNING ? job.attempt() : 0);
    }
}
