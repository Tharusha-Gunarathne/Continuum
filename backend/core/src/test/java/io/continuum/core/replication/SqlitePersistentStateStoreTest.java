package io.continuum.core.replication;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SqlitePersistentStateStoreTest {

    @TempDir
    Path directory;
    private SqlitePersistentStateStore store;

    @BeforeEach
    void open() {
        store = new SqlitePersistentStateStore(directory.resolve("raft-state.db"));
    }

    @AfterEach
    void close() {
        store.close();
    }

    private void assertState(long term, Optional<String> vote) {
        assertEquals(term, store.currentTerm());
        assertEquals(vote, store.votedFor());
    }

    @Test
    void newNodeHasTermZeroAndNoVote() {
        assertState(0, Optional.empty());
    }

    @Test
    void termAndVoteSurviveARestart() {
        store.save(3, Optional.of("node-2"));
        close();
        open();
        assertState(3, Optional.of("node-2"));
    }

    @Test
    void newTermClearsTheVoteAfterARestartToo() {
        store.save(3, Optional.of("node-2"));
        store.save(4, Optional.empty());
        close();
        open();
        assertState(4, Optional.empty());
    }

    @Test
    void canVoteLaterInTheSameTermAndRepeatTheVote() {
        store.save(3, Optional.empty());
        store.save(3, Optional.of("node-2"));
        store.save(3, Optional.of("node-2"));
        assertState(3, Optional.of("node-2"));
    }

    @Test
    void rejectsASecondVoteInTheSameTerm() {
        store.save(3, Optional.of("node-2"));
        assertThrows(IllegalStateException.class, () -> store.save(3, Optional.of("node-3")));
        assertThrows(IllegalStateException.class, () -> store.save(3, Optional.empty()));
        assertState(3, Optional.of("node-2"));
    }

    @Test
    void rejectsAnOlderTerm() {
        store.save(3, Optional.empty());
        assertThrows(IllegalStateException.class, () -> store.save(2, Optional.empty()));
        assertState(3, Optional.empty());
    }
}
