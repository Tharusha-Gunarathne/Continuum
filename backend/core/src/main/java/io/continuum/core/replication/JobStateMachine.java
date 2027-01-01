package io.continuum.core.replication;

import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.SubmitJob;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

public final class JobStateMachine implements StateMachine {

    private final Map<String, Job> jobs = new HashMap<>();
    private long lastApplied;

    @Override
    public synchronized ApplyResult apply(long index, Command command) {
        if (index != lastApplied + 1) {
            throw new IllegalArgumentException("expected index " + (lastApplied + 1) + " but got " + index);
        }
        ApplyResult result = switch (command.getKindCase()) {
            case NOOP, READ_BARRIER -> new ApplyResult(Status.OK, "", 0);
            case SUBMIT_JOB -> submit(command.getSubmitJob());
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
        String jobId = submit.getJobId();
        if (jobs.containsKey(jobId)) {
            return new ApplyResult(Status.INVALID_STATE, jobId, 0);
        }
        jobs.put(jobId, Job.queued(submit));
        return new ApplyResult(Status.OK, jobId, 0);
    }
}
