package io.continuum.worker;

import java.util.Map;

/** Finds the task for a job type. */
public final class Tasks {

    private static final Map<String, Task> BY_TYPE = Map.of(
            "hash", new HashTask(),
            "prime-count", new PrimeCountTask(),
            "flaky", new FlakyTask());

    private Tasks() {
    }

    public static Task forType(String type) {
        Task task = BY_TYPE.get(type);
        if (task == null) {
            throw new IllegalArgumentException("unknown task type: " + type);
        }
        return task;
    }
}
