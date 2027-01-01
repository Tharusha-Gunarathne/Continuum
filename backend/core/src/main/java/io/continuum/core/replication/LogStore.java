package io.continuum.core.replication;

import io.continuum.protocol.v1.LogEntry;

import java.util.List;
import java.util.Optional;

/** The Raft log of one node. The first entry has index 1. An empty log has last index 0 and last term 0. */
public interface LogStore {

    /**
     * Adds entries to the end of the log. All entries are durable before this returns, or none are stored.
     *
     * @throws IllegalArgumentException if the indexes do not continue from {@link #lastIndex()} without a gap
     */
    void append(List<LogEntry> entries);

    /** Deletes the entry at {@code index} and all later entries. Does nothing if the log is shorter. */
    void truncateFrom(long index);

    Optional<LogEntry> entryAt(long index);

    long lastIndex();

    long lastTerm();

    /**
     * Returns the term of the entry at {@code index}. Index 0 (before the first entry) has term 0.
     *
     * @throws java.util.NoSuchElementException if the log has no entry at {@code index}
     */
    long termAt(long index);
}
