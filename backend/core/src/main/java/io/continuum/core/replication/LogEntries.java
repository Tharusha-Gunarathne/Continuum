package io.continuum.core.replication;

import io.continuum.protocol.v1.LogEntry;

import java.util.List;

final class LogEntries {

    private LogEntries() {}

    /** Both stores use this check, so tests with the in-memory store find the same errors. */
    static void requireContiguous(long lastIndex, List<LogEntry> entries) {
        long expected = lastIndex + 1;
        for (LogEntry entry : entries) {
            if (entry.getIndex() != expected) {
                throw new IllegalArgumentException(
                        "expected log index " + expected + " but got " + entry.getIndex());
            }
            expected++;
        }
    }

    static void requireValidTruncateIndex(long index) {
        if (index < 1) {
            throw new IllegalArgumentException("log indexes start at 1, got " + index);
        }
    }
}
