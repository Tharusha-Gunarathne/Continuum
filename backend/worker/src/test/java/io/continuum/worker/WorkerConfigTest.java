package io.continuum.worker;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class WorkerConfigTest {

    @Test
    void shouldLoadValidConfiguration() {
        Map<String, String> environment = Map.of(
                "WORKER_ID", "worker-1",
                "SCHEDULERS", "localhost:8001,localhost:8002",
                "POLL_MILLIS", "2000"
        );

        WorkerConfig config =
                WorkerConfig.fromEnvironment(environment);

        assertEquals("worker-1", config.workerId());
        assertEquals(
                List.of("localhost:8001", "localhost:8002"),
                config.schedulers()
        );
        assertEquals(2000, config.pollMillis());
    }

    @Test
    void shouldRejectMissingWorkerId() {
        Map<String, String> environment = Map.of(
                "SCHEDULERS", "localhost:8001"
        );

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> WorkerConfig.fromEnvironment(environment)
        );

        assertEquals("WORKER_ID is required", exception.getMessage());
    }

    @Test
    void shouldRejectMissingSchedulers() {
        Map<String, String> environment = Map.of(
                "WORKER_ID", "worker-1"
        );

        IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class,
                () -> WorkerConfig.fromEnvironment(environment)
        );

        assertEquals("SCHEDULERS is required", exception.getMessage());
    }
}