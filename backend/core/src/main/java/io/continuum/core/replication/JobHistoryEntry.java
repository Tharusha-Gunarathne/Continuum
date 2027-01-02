package io.continuum.core.replication;

/**
 * One command that used a job, including a rejected command.
 *
 * @param state    the job state after the command
 * @param attempt  the job attempt after the command
 * @param workerId the worker of the job after the command, or an empty string
 */
public record JobHistoryEntry(
        long logIndex,
        String command,
        ApplyResult.Status status,
        JobState state,
        long attempt,
        String workerId) {}
