package io.continuum.scheduler;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyResult;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.Job;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.ExpireClaim;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Runs on the leader. Takes back jobs from workers that stop sending heartbeats. */
public class LeaseManager implements AutoCloseable {

    private static final long CHECK_MILLIS = 500;

    private record Lease(long token, long lastHeardNanos) {}

    private final ConsensusModule consensus;
    private final CommandRunner commands;
    private final Supplier<List<Job>> runningJobs;
    private final long leaseNanos;
    private final LongSupplier monotonicNanos;
    private final LongSupplier wallMillis;

    // Job ID to lease. Only in memory: it is not replicated through Raft.
    private final Map<String, Lease> leases = new HashMap<>();
    private long term = -1;
    private ScheduledExecutorService timer;

    public LeaseManager(ConsensusModule consensus, CommandRunner commands, Supplier<List<Job>> runningJobs,
                        long leaseMillis, LongSupplier monotonicNanos, LongSupplier wallMillis) {
        this.consensus = consensus;
        this.commands = commands;
        this.runningJobs = runningJobs;
        this.leaseNanos = TimeUnit.MILLISECONDS.toNanos(leaseMillis);
        this.monotonicNanos = monotonicNanos;
        this.wallMillis = wallMillis;
    }

    public synchronized void start() {
        timer = Executors.newSingleThreadScheduledExecutor();
        timer.scheduleWithFixedDelay(() -> {
            try {
                tick();
            } catch (RuntimeException e) {
                // Without this catch, one error would stop all later checks.
                System.err.println("Lease check failed: " + e.getMessage());
            }
        }, CHECK_MILLIS, CHECK_MILLIS, TimeUnit.MILLISECONDS);
    }

    /** Renews the lease only if the worker and the fencing token match the running job. */
    public synchronized void heartbeat(String workerId, String jobId, long token) {
        if (!consensus.isLeader()) {
            return;
        }
        forgetOldTerm();
        boolean matches = runningJobs.get().stream().anyMatch(job -> job.jobId().equals(jobId)
                && job.workerId().equals(workerId) && job.attempt() == token);
        if (matches) {
            leases.put(jobId, new Lease(token, monotonicNanos.getAsLong()));
        }
    }

    /** One check. @return the expiry commands that this check proposed */
    public synchronized List<CompletableFuture<ApplyResult>> tick() {
        List<CompletableFuture<ApplyResult>> proposed = new ArrayList<>();
        if (!consensus.isLeader()) {
            leases.clear();
            return proposed;
        }
        forgetOldTerm();

        List<Job> running = runningJobs.get();
        Set<String> ids = running.stream().map(Job::jobId).collect(Collectors.toSet());
        leases.keySet().retainAll(ids);

        long now = monotonicNanos.getAsLong();
        for (Job job : running) {
            Lease lease = leases.get(job.jobId());
            if (lease == null || lease.token() != job.attempt()) {
                // A new claim, or a new leader: give one full lease.
                leases.put(job.jobId(), new Lease(job.attempt(), now));
            } else if (now - lease.lastHeardNanos() > leaseNanos) {
                // Wait another lease time before this is proposed again.
                leases.put(job.jobId(), new Lease(lease.token(), now));
                proposed.add(commands.run(Command.newBuilder()
                        .setExpireClaim(ExpireClaim.newBuilder()
                                .setJobId(job.jobId())
                                .setFencingToken(lease.token())
                                .setNowMillis(wallMillis.getAsLong()))
                        .build()));
            }
        }
        return proposed;
    }

    private void forgetOldTerm() {
        if (consensus.currentTerm() != term) {
            leases.clear();
            term = consensus.currentTerm();
        }
    }

    @Override
    public synchronized void close() {
        if (timer != null) {
            timer.shutdownNow();
        }
    }
}
