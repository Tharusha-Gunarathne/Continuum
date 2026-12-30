package io.continuum.core.consensus;

import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.RequestVoteRequest;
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

    private boolean askForVote(RaftNode node, long term, String candidateId) {
        RequestVoteRequest request = RequestVoteRequest.newBuilder()
                .setTerm(term)
                .setCandidateId(candidateId)
                .build();
        return node.handleRequestVote(request, 0).getVoteGranted();
    }

    @Test
    void votesForOnlyOneCandidatePerTerm() {
        RaftNode node = new RaftNode();

        assertTrue(askForVote(node, 5, "node-2"));   // first request in term 5
        assertFalse(askForVote(node, 5, "node-3"));   // another candidate, same term
        assertTrue(askForVote(node, 5, "node-2"));   // node-2 asks again
        assertFalse(askForVote(node, 3, "node-2"));   // old term
        assertTrue(askForVote(node, 6, "node-3"));   // new term
    }

    private boolean askWithLog(RaftNode node, long lastLogTerm, long lastLogIndex) {
        RequestVoteRequest request = RequestVoteRequest.newBuilder()
                .setTerm(5)
                .setCandidateId("node-2")
                .setLastLogTerm(lastLogTerm)
                .setLastLogIndex(lastLogIndex)
                .build();
        return node.handleRequestVote(request, 0).getVoteGranted();
    }

    @Test
    void votesOnlyForAnUpToDateLog() {
        RaftNode node = new RaftNode();
        node.log().add(LogEntry.newBuilder().setIndex(1).setTerm(4).build());

        assertFalse(askWithLog(node, 3, 9));   // older last term, longer log
        assertFalse(askWithLog(node, 4, 0));   // same term, shorter log
        assertTrue(askWithLog(node, 4, 1));    // same term, same length
        assertTrue(askWithLog(node, 4, 2));    // same term, longer log
        assertTrue(askWithLog(node, 5, 1));    // newer last term
    }
}