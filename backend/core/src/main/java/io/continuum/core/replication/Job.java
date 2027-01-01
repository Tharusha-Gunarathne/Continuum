package io.continuum.core.replication;

import io.continuum.protocol.v1.SubmitJob;

/**
 * {@code attempt} counts the claims of this job. The newest claim uses it as the fencing token, so it
 * never goes back. {@code failures} and {@code expiredLeases} decide when the job is not tried again.
 */
public record Job(
        String jobId,
        String requestId,
        String type,
        String payload,
        long submittedAtMillis,
        JobState state,
        long attempt,
        int failures,
        int expiredLeases,
        String workerId,
        long leaseMillis,
        String result,
        String failureReason) {

    static Job queued(SubmitJob submit) {
        return new Job(submit.getJobId(), submit.getRequestId(), submit.getType(), submit.getPayload(),
                submit.getSubmittedAtMillis(), JobState.QUEUED, 0, 0, 0, "", 0, "", "");
    }

    Job claimedBy(String newWorkerId, long newLeaseMillis) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.RUNNING, attempt + 1, failures, expiredLeases, newWorkerId, newLeaseMillis, "", failureReason);
    }

    Job completed(String newResult) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.COMPLETED, attempt, failures, expiredLeases, workerId, 0, newResult, failureReason);
    }

    Job afterFailure(String reason, int maxFailures) {
        return retriedOrFailed(failures + 1, expiredLeases, failures + 1 < maxFailures, reason);
    }

    Job afterExpiredLease(int maxExpiredLeases) {
        return retriedOrFailed(failures, expiredLeases + 1, expiredLeases + 1 < maxExpiredLeases, "lease expired");
    }

    private Job retriedOrFailed(int newFailures, int newExpiredLeases, boolean retry, String reason) {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                retry ? JobState.QUEUED : JobState.FAILED, attempt, newFailures, newExpiredLeases,
                retry ? "" : workerId, 0, "", reason);
    }

    Job cancelled() {
        return new Job(jobId, requestId, type, payload, submittedAtMillis,
                JobState.CANCELLED, attempt, failures, expiredLeases, workerId, 0, "", failureReason);
    }
}
