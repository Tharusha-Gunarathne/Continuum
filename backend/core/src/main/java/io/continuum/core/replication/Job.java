package io.continuum.core.replication;

import io.continuum.protocol.v1.SubmitJob;

/** {@code attempt} counts the claims of this job. The newest claim uses it as the fencing token. */
public record Job(String jobId, String type, String payload, long submittedAtMillis, JobState state, long attempt) {

    static Job queued(SubmitJob submit) {
        return new Job(submit.getJobId(), submit.getType(), submit.getPayload(),
                submit.getSubmittedAtMillis(), JobState.QUEUED, 0);
    }
}
