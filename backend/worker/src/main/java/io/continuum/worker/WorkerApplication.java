package io.continuum.worker;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class WorkerApplication {

    public static void main(String[] args) {

        WorkerConfig config;

        try {
            config = WorkerConfig.fromEnvironment(System.getenv());
        } catch (Exception e) {
            System.err.println("Worker configuration error: " + e.getMessage());
            System.exit(1);
            return;
        }

        Map<String, SchedulerApi> schedulers = new LinkedHashMap<>();
        List<GrpcSchedulerApi> connections = new ArrayList<>();
        for (String address : config.schedulers()) {
            GrpcSchedulerApi connection = new GrpcSchedulerApi(address);
            connections.add(connection);
            schedulers.put(address, connection);
        }
        WorkerLoop loop = new WorkerLoop(config.workerId(), new LeaderCaller(schedulers), config.pollMillis());

        // A separate thread, so heartbeats continue while a task runs.
        ScheduledExecutorService heartbeats = Executors.newSingleThreadScheduledExecutor();
        heartbeats.scheduleWithFixedDelay(() -> {
            try {
                loop.heartbeat();
            } catch (RuntimeException e) {
                // Without this catch, one error would stop all later heartbeats.
                System.err.println("Heartbeat error: " + e.getMessage());
            }
        }, 0, 1, TimeUnit.SECONDS);

        Thread workerThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutdown signal received...");
            workerThread.interrupt();
            try {
                workerThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        System.out.println("Worker " + config.workerId() + " started. Schedulers: " + config.schedulers());

        try {
            while (!Thread.currentThread().isInterrupted()) {
                if (!loop.runOnce()) {
                    Thread.sleep(config.pollMillis());
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            heartbeats.shutdownNow();
            connections.forEach(GrpcSchedulerApi::close);
            System.out.println("Worker stopped cleanly.");
        }
    }
}
