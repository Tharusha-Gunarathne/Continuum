package io.continuum.core.consensus;

import org.junit.jupiter.api.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RaftNodeTest {
    @Test
    void higherTermIsTakenAndLowerTermIsIgnored() {
        RaftNode node = new RaftNode();

        node.observeTerm(5);
        assertEquals(5, node.currentTerm());

        node.observeTerm(3);
        assertEquals(5, node.currentTerm());
    }

    @Test
    void timesOutOnlyAfterTheDeadline() {
        RaftNode node = new RaftNode();
        node.resetElectionTimer(0);

        assertFalse(node.electionTimedOut(TimeUnit.MILLISECONDS.toNanos(100)));
        assertTrue(node.electionTimedOut(TimeUnit.MILLISECONDS.toNanos(400)));
    }
}