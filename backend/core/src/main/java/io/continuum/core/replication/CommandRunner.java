package io.continuum.core.replication;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.ReadBarrier;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Sends a command through Raft and waits until this node has applied it. */
public final class CommandRunner {

    private final ConsensusModule consensus;
    private final ApplyLoop applyLoop;
    private final Duration timeout;

    public CommandRunner(ConsensusModule consensus, ApplyLoop applyLoop, Duration timeout) {
        this.consensus = consensus;
        this.applyLoop = applyLoop;
        this.timeout = timeout;
    }

    /**
     * Fails with {@link NotLeaderException} on a follower, and with a
     * {@link java.util.concurrent.TimeoutException} if the command does not commit in time.
     * After a timeout the command can still commit later.
     */
    public CompletableFuture<ApplyResult> run(Command command) {
        if (!consensus.isLeader()) {
            return CompletableFuture.failedFuture(new NotLeaderException(consensus.leaderId()));
        }
        return consensus.propose(command.toByteArray())
                .thenCompose(index -> applyLoop.resultOf(index, command))
                .orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * When the result is ready, the local job state contains every command that was committed before this call.
     * An old leader cannot commit the barrier, so it cannot answer a strong read with old data.
     */
    public CompletableFuture<ApplyResult> readBarrier() {
        // The unique ID lets ApplyLoop see if another barrier took this log index.
        return run(Command.newBuilder()
                .setReadBarrier(ReadBarrier.newBuilder().setRequestId(UUID.randomUUID().toString()))
                .build());
    }
}
