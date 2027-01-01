package io.continuum.core.replication;

import com.google.protobuf.InvalidProtocolBufferException;
import io.continuum.core.consensus.ConsensusModule;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.LogEntry;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/** Applies committed log entries in order and gives each result to the caller that waits for it. */
public final class ApplyLoop implements AutoCloseable {

    private static final System.Logger LOG = System.getLogger(ApplyLoop.class.getName());
    private static final long POLL_MILLIS = 5;
    private static final int KEPT_RESULTS = 1_000;

    private final ConsensusModule consensus;
    private final LogStore log;
    private final StateMachine stateMachine;
    private final ScheduledExecutorService executor =
            Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("apply-loop").daemon().factory());

    private final Map<Long, Waiter> waiters = new HashMap<>();
    private final Map<Long, Applied> recent = new LinkedHashMap<>() {
        @Override
        protected boolean removeEldestEntry(Map.Entry<Long, Applied> eldest) {
            return size() > KEPT_RESULTS;
        }
    };
    private RuntimeException stopCause;

    private record Applied(Command command, ApplyResult result) {}

    private record Waiter(Command command, CompletableFuture<ApplyResult> future) {
        void complete(Applied applied) {
            if (applied.command().equals(command)) {
                future.complete(applied.result());
            } else {
                future.completeExceptionally(new IllegalStateException("a new leader replaced the log entry"));
            }
        }
    }

    public ApplyLoop(ConsensusModule consensus, LogStore log, StateMachine stateMachine) {
        this.consensus = consensus;
        this.log = log;
        this.stateMachine = stateMachine;
    }

    public void start() {
        executor.scheduleWithFixedDelay(this::applyOrStop, 0, POLL_MILLIS, TimeUnit.MILLISECONDS);
    }

    /**
     * Returns the result of {@code command}, proposed at {@code index}. Fails if another command was committed there.
     * The entry may never commit, so the caller must set a timeout.
     */
    public synchronized CompletableFuture<ApplyResult> resultOf(long index, Command command) {
        Waiter waiter = new Waiter(command, new CompletableFuture<>());
        Applied applied = recent.get(index);
        if (applied != null) {
            waiter.complete(applied);
        } else if (stopCause != null) {
            waiter.future().completeExceptionally(stopCause);
        } else if (index <= stateMachine.lastApplied()) {
            waiter.future().completeExceptionally(new IllegalStateException("result of index " + index + " is gone"));
        } else {
            Waiter previous = waiters.put(index, waiter);
            if (previous != null) {
                previous.future().completeExceptionally(
                        new IllegalStateException("another command was proposed at index " + index));
            }
        }
        return waiter.future();
    }

    synchronized void applyCommitted() {
        long commitIndex = consensus.commitIndex();
        while (stateMachine.lastApplied() < commitIndex) {
            long index = stateMachine.lastApplied() + 1;
            LogEntry entry = log.entryAt(index)
                    .orElseThrow(() -> new IllegalStateException("committed entry " + index + " is not in the log"));
            Command command = decode(entry);
            Applied applied = new Applied(command, stateMachine.apply(index, command));
            recent.put(index, applied);
            Waiter waiter = waiters.remove(index);
            if (waiter != null) {
                waiter.complete(applied);
            }
        }
    }

    private static Command decode(LogEntry entry) {
        try {
            return Command.parseFrom(entry.getCommand());
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalStateException("cannot decode log entry " + entry.getIndex(), e);
        }
    }

    private void applyOrStop() {
        try {
            applyCommitted();
        } catch (RuntimeException e) {
            // Skipping the entry would make this node different from the others.
            LOG.log(System.Logger.Level.ERROR, "apply loop stopped", e);
            stop(e);
        }
    }

    private synchronized void stop(RuntimeException cause) {
        if (stopCause == null) {
            stopCause = cause;
        }
        executor.shutdown();
        waiters.values().forEach(waiter -> waiter.future().completeExceptionally(stopCause));
        waiters.clear();
    }

    @Override
    public void close() {
        stop(new IllegalStateException("apply loop is closed"));
    }
}
