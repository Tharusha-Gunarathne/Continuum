package io.continuum.core.replication;

import io.continuum.protocol.v1.LogEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

/** A log for tests. It loses all entries when the process stops. */
public final class InMemoryLogStore implements LogStore {

    // The entry with log index i is at list position i - 1.
    private final List<LogEntry> log = new ArrayList<>();

    @Override
    public synchronized void append(List<LogEntry> entries) {
        LogEntries.requireContiguous(lastIndex(), entries);
        log.addAll(entries);
    }

    @Override
    public synchronized void truncateFrom(long index) {
        LogEntries.requireValidTruncateIndex(index);
        if (index <= log.size()) {
            log.subList((int) index - 1, log.size()).clear();
        }
    }

    @Override
    public synchronized Optional<LogEntry> entryAt(long index) {
        return index < 1 || index > log.size() ? Optional.empty() : Optional.of(log.get((int) index - 1));
    }

    @Override
    public synchronized long lastIndex() {
        return log.size();
    }

    @Override
    public synchronized long lastTerm() {
        return termAt(lastIndex());
    }

    @Override
    public synchronized long termAt(long index) {
        if (index == 0) {
            return 0;
        }
        return entryAt(index)
                .orElseThrow(() -> new NoSuchElementException("no log entry at index " + index))
                .getTerm();
    }
}
