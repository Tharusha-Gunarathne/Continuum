package io.continuum.core.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqliteLogStoreTest extends LogStoreContract {

    @TempDir
    Path directory;
    private SqliteLogStore store;

    @Override
    LogStore createLog() {
        store = new SqliteLogStore(directory.resolve("raft-log.db"));
        return store;
    }

    @AfterEach
    void tearDown() {
        store.close();
    }

    @Test
    void logSurvivesARestart() {
        log.append(List.of(entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c")));
        log.truncateFrom(3);

        store.close();
        LogStore reopened = createLog();

        assertEquals(2, reopened.lastIndex());
        assertEquals(1, reopened.lastTerm());
        assertEquals(Optional.of(entry(2, 1, "b")), reopened.entryAt(2));
    }
}
