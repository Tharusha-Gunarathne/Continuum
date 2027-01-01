package io.continuum.core.replication;

import java.util.Optional;

/** The Raft values that a node must remember after a restart. A new node has term 0 and no vote. */
public interface PersistentStateStore {

    long currentTerm();

    Optional<String> votedFor();

    /**
     * Saves both values together. They are durable before this returns. Call it before the RPC reply.
     *
     * @throws IllegalStateException if the term goes back, or a vote changes in the same term
     */
    void save(long term, Optional<String> votedFor);
}
