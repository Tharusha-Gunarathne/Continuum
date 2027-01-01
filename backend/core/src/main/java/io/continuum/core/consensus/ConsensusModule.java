package io.continuum.core.consensus;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

public interface ConsensusModule {
    CompletableFuture<Long> propose(byte[] command);
    boolean isLeader();
    Optional<String> leaderId();
    long currentTerm();
    long commitIndex();
}
