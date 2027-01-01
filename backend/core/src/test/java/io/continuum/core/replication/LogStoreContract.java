package io.continuum.core.replication;

import com.google.protobuf.ByteString;
import io.continuum.protocol.v1.LogEntry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** The rules that every LogStore must follow. Each implementation runs the same tests. */
abstract class LogStoreContract {

    LogStore log;

    abstract LogStore createLog();

    @BeforeEach
    void setUp() {
        log = createLog();
    }

    static LogEntry entry(long index, long term, String command) {
        return LogEntry.newBuilder()
                .setIndex(index)
                .setTerm(term)
                .setCommand(ByteString.copyFromUtf8(command))
                .build();
    }

    @Test
    void emptyLogStartsAtZero() {
        assertEquals(0, log.lastIndex());
        assertEquals(0, log.lastTerm());
        assertEquals(0, log.termAt(0));
        assertEquals(Optional.empty(), log.entryAt(0));
        assertEquals(Optional.empty(), log.entryAt(1));
    }

    @Test
    void appendedEntriesCanBeRead() {
        log.append(List.of(entry(1, 1, "a"), entry(2, 1, "b")));
        log.append(List.of(entry(3, 2, "c")));

        assertEquals(3, log.lastIndex());
        assertEquals(2, log.lastTerm());
        assertEquals(1, log.termAt(2));
        assertEquals(Optional.of(entry(2, 1, "b")), log.entryAt(2));
    }

    @Test
    void emptyCommandAndEmptyAppendAreAllowed() {
        log.append(List.of());
        log.append(List.of(LogEntry.newBuilder().setIndex(1).setTerm(1).build()));

        assertEquals(1, log.lastIndex());
        assertEquals(ByteString.EMPTY, log.entryAt(1).orElseThrow().getCommand());
    }

    @Test
    void appendRejectsGapsAndDuplicatesAndStoresNothing() {
        log.append(List.of(entry(1, 1, "a")));

        assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(3, 1, "gap"))));
        assertThrows(IllegalArgumentException.class, () -> log.append(List.of(entry(1, 1, "duplicate"))));
        assertThrows(IllegalArgumentException.class,
                () -> log.append(List.of(entry(2, 1, "good"), entry(4, 1, "gap"))));

        assertEquals(1, log.lastIndex());
    }

    @Test
    void followerReplacesConflictingEntries() {
        log.append(List.of(entry(1, 1, "a"), entry(2, 1, "old"), entry(3, 1, "old")));

        log.truncateFrom(2);
        assertEquals(1, log.lastIndex());
        assertEquals(Optional.empty(), log.entryAt(3));

        log.append(List.of(entry(2, 2, "new")));
        assertEquals(Optional.of(entry(2, 2, "new")), log.entryAt(2));
        assertEquals(2, log.lastTerm());
    }

    @Test
    void truncateAfterTheEndDoesNothing() {
        log.append(List.of(entry(1, 1, "a")));
        log.truncateFrom(2);
        assertEquals(1, log.lastIndex());
    }

    @Test
    void truncateRejectsIndexZero() {
        assertThrows(IllegalArgumentException.class, () -> log.truncateFrom(0));
    }

    @Test
    void termAtRejectsAMissingIndex() {
        assertThrows(NoSuchElementException.class, () -> log.termAt(1));
    }
}
