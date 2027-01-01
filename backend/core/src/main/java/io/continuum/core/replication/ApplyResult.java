package io.continuum.core.replication;

/**
 * The result of one applied command.
 *
 * @param jobId        the job that the command used, or an empty string
 * @param fencingToken the token of the current claim, or 0 if the job has no claim
 */
public record ApplyResult(Status status, String jobId, long fencingToken) {

    public enum Status {
        OK,
        JOB_NOT_FOUND,
        /** The job state does not allow the command, for example a claim of a RUNNING job. */
        INVALID_STATE,
        /** The result came from an old claim. */
        STALE_TOKEN,
        /** The requestId was used before with a different payload. */
        REQUEST_ID_CONFLICT
    }
}
