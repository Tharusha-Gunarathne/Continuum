package io.continuum.core.replication;

import io.continuum.protocol.v1.SubmitJob;

/** {@code attempt} counts the claims of this job. The newest claim uses it as the fencing token. */
public record Job(
        String jobId,
        String requestId,
        String type,
        String payload,
        long submittedAtMillis,
        JobState state,
        long attempt,
        String workerId,
        long leaseMillis,
        String result,
        String failureReason) {

    static Job queued(SubmitJob submit) {
        return new Job(submit.getJobId(), submit.getRequestId(), submit.getType(), submit.getPayload(),
                submit.getSubmittedAtMillis(), JobState.QUEUED, 0, "", 0, "", "");
    }

    Job claimedBy(String newWorkerId, long newLeaseMillis) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.RUNNING, attempt + 1, newWorkerId, newLeaseMillis, "", failureReason);
    }

    Job completed(String newResult) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.COMPLETED, attempt, workerId, 0, newResult, failureReason);
    }

    Job requeued(String reason) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.QUEUED, attempt, "", 0, "", reason);
    }

    Job failed(String reason) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.FAILED, attempt, workerId, 0, "", reason);
    }

    Job cancelled() {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.CANCELLED, attempt, workerId, 0, "", failureReason);
    }
}
