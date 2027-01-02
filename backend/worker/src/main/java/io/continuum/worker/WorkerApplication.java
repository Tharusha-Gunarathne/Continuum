package io.continuum.worker;

import java.util.concurrent.atomic.AtomicBoolean;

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

        System.out.println("Worker starting...");
        System.out.println("Worker ID: " + config.workerId());
        System.out.println("Schedulers: " + config.schedulers());
        System.out.println("Poll interval: " + config.pollMillis() + " ms");

        AtomicBoolean running = new AtomicBoolean(true);
        Thread workerThread = Thread.currentThread();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    System.out.println("\nShutdown signal received...");
    running.set(false);
    workerThread.interrupt();

    try {
        workerThread.join();
    } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
    }
}));

        System.out.println("Worker main loop started.");

        while (running.get()) {
            try {
                for (String scheduler : config.schedulers()) {
                    if (!running.get()) {
                        break;
                    }

                    System.out.println("Sending Heartbeat to " + scheduler);

                    System.out.println("ClaimJob request to " + scheduler);

                    System.out.println("No job available from " + scheduler);
                }

                if (running.get()) {
                    System.out.println(
                            "Waiting " + config.pollMillis() + " ms..."
                    );
                    Thread.sleep(config.pollMillis());
                }

            } catch (InterruptedException e) {
                running.set(false);
                Thread.currentThread().interrupt();
            }
        }

        System.out.println("Worker stopped cleanly.");
    }
}