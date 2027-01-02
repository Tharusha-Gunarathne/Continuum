
package io.continuum.worker;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

public record WorkerConfig(
        String workerId,
        List<String> schedulers,
        long pollMillis
) {

    public WorkerConfig {
        if (workerId == null || workerId.isBlank()) {
            throw new IllegalArgumentException("WORKER_ID is required");
        }

        if (schedulers == null || schedulers.isEmpty()
                || schedulers.stream().anyMatch(
                        address -> address == null || address.isBlank())) {
            throw new IllegalArgumentException("SCHEDULERS is required");
        }

        if (pollMillis <= 0) {
            throw new IllegalArgumentException(
                    "POLL_MILLIS must be greater than zero"
            );
        }

        workerId = workerId.trim();
        schedulers = List.copyOf(schedulers);
    }

    public static WorkerConfig fromEnvironment(
            Map<String, String> environment) {

        if (environment == null) {
            throw new IllegalArgumentException(
                    "Environment configuration is required"
            );
        }

        String workerId = environment.get("WORKER_ID");
        String schedulerValue = environment.get("SCHEDULERS");

        if (schedulerValue == null || schedulerValue.isBlank()) {
            throw new IllegalArgumentException("SCHEDULERS is required");
        }

        List<String> schedulers = Arrays.stream(
                schedulerValue.split(",", -1)
        ).map(String::trim).toList();

        long pollMillis;

        try {
            pollMillis = Long.parseLong(
                    environment.getOrDefault("POLL_MILLIS", "1000")
            );
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                    "POLL_MILLIS must be a valid number", e
            );
        }

        return new WorkerConfig(workerId, schedulers, pollMillis);
    }
}
