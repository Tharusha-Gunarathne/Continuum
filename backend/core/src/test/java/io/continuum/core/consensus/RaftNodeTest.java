package io.continuum.core.consensus;

import io.continuum.protocol.v1.*;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RaftNodeTest {
    @Test
    void higherTermIsTakenAndLowerTermIsIgnored() {
        RaftNode node = new RaftNode("node-1");

        node.observeTerm(5);
        assertEquals(5, node.currentTerm());

        node.observeTerm(3);
        assertEquals(5, node.currentTerm());
    }

    @Test
    void timesOutOnlyAfterTheDeadline() {
        RaftNode node = new RaftNode("node-1");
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
        RaftNode node = new RaftNode("node-1");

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
        RaftNode node = new RaftNode("node-1");
        node.log().add(LogEntry.newBuilder().setIndex(1).setTerm(4).build());

        assertFalse(askWithLog(node, 3, 9));   // older last term, longer log
        assertFalse(askWithLog(node, 4, 0));   // same term, shorter log
        assertTrue(askWithLog(node, 4, 1));    // same term, same length
        assertTrue(askWithLog(node, 4, 2));    // same term, longer log
        assertTrue(askWithLog(node, 5, 1));    // newer last term
    }

    private RequestVoteResponse yes(long term) {
        return RequestVoteResponse.newBuilder().setTerm(term).setVoteGranted(true).build();
    }

    @Test
    void becomesLeaderOnlyWithAMajorityOfThisTerm() {
        RaftNode node = new RaftNode("node-1");
        node.startElection(0);                              // term 1 fails
        node.startElection(0);                              // term 2 starts

        node.handleVoteResponse("node-2", yes(1), 5);       // late vote from term 1
        node.handleVoteResponse("node-3", yes(2), 5);
        node.handleVoteResponse("node-3", yes(2), 5);       // the same vote again
        assertEquals(Role.CANDIDATE, node.role());

        node.handleVoteResponse("node-4", yes(2), 5);
        assertEquals(Role.LEADER, node.role());
    }

    @Test
    void candidateStepsDownForAHigherTerm() {
        RaftNode node = new RaftNode("node-1");
        node.startElection(0);

        RequestVoteResponse no = RequestVoteResponse.newBuilder().setTerm(7).setVoteGranted(false).build();
        node.handleVoteResponse("node-2", no, 5);

        assertEquals(Role.FOLLOWER, node.role());
        assertEquals(no.getTerm(), node.currentTerm());
    }

    private AppendEntriesRequest heartbeat(long term) {
        return AppendEntriesRequest.newBuilder().setTerm(term).setLeaderId("node-2").build();
    }

    @Test
    void heartbeatStopsAnElection() {
        RaftNode node = new RaftNode("node-1");
        node.startElection(0);                                     // candidate in term 1
        long later = TimeUnit.MILLISECONDS.toNanos(1000);

        assertTrue(node.handleAppendEntries(heartbeat(1), later).getSuccess());
        assertEquals(Role.FOLLOWER, node.role());
        assertEquals("node-2", node.leaderId());
        assertFalse(node.electionTimedOut(later));                 // the timer was restarted

        assertFalse(node.handleAppendEntries(heartbeat(0), later).getSuccess());   // an old leader
    }

    private LogEntry entry(long index, long term) {
        return LogEntry.newBuilder().setIndex(index).setTerm(term).build();
    }

    private RaftNode nodeWithTerms(long... terms) {
        RaftNode node = new RaftNode("node-1");
        for (long term : terms) {
            node.log().add(entry(node.lastLogIndex() + 1, term));
        }
        return node;
    }

    private AppendEntriesRequest append(long prevIndex, long prevTerm, LogEntry... entries) {
        return AppendEntriesRequest.newBuilder()
                .setTerm(3)
                .setLeaderId("node-2")
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(prevTerm)
                .addAllEntries(List.of(entries))
                .build();
    }

    private List<Long> termsIn(RaftNode node) {
        return node.log().stream().map(LogEntry::getTerm).toList();
    }

    @Test
    void refusesWhenThePreviousEntryIsMissing() {
        RaftNode node = nodeWithTerms(2, 2, 2);

        assertFalse(node.handleAppendEntries(append(5, 2, entry(6, 3)), 0).getSuccess());
        assertEquals(List.of(2L, 2L, 2L), termsIn(node));      // nothing changed
    }

    @Test
    void refusesWhenThePreviousEntryHasAnotherTerm() {
        RaftNode node = nodeWithTerms(1, 1, 1);

        // the leader says: before this comes entry 3, term 2
        assertFalse(node.handleAppendEntries(append(3, 2, entry(4, 3)), 0).getSuccess());
        assertEquals(List.of(1L, 1L, 1L), termsIn(node));
    }

    @Test
    void replacesAConflictAndEverythingAfterIt() {
        RaftNode node = nodeWithTerms(2, 2, 2);

        // before this comes entry 1, term 2. It carries entry 2 from term 3
        assertTrue(node.handleAppendEntries(append(1, 2, entry(2, 3)), 0).getSuccess());
        assertEquals(List.of(2L, 3L), termsIn(node));
    }

    @Test
    void lateMessageDeletesNothing() {
        RaftNode node = nodeWithTerms(2, 2, 2);

        // before this comes entry 1, term 2. It carries entry 2, which you already have
        assertTrue(node.handleAppendEntries(append(1, 2, entry(2, 2)), 0).getSuccess());
        assertEquals(List.of(2L, 2L, 2L), termsIn(node));

        // an old heartbeat: the same message without entries
        assertTrue(node.handleAppendEntries(append(0, 0), 0).getSuccess());
        assertEquals(List.of(2L, 2L, 2L), termsIn(node));
    }

    @Test
    void emptyLogAcceptsTheFirstEntry() {
        RaftNode node = new RaftNode("node-1");

        // nothing comes before entry 1
        assertTrue(node.handleAppendEntries(append(0, 0, entry(1, 3)), 0).getSuccess());
        assertEquals(List.of(3L), termsIn(node));
    }

    private void becomeLeader(RaftNode node) {
        node.startElection(0);
        node.handleVoteResponse("node-2", yes(node.currentTerm()), 3);
    }

    private AppendEntriesResponse answer(long term, boolean success) {
        return AppendEntriesResponse.newBuilder().setTerm(term).setSuccess(success).build();
    }

    @Test
    void ignoresAnAnswerToAMessageFromAnOldTerm() {
        RaftNode node = new RaftNode("node-1");
        becomeLeader(node); // leader in term 1
        AppendEntriesRequest old = node.createAppendEntries("node-2").orElseThrow();

        becomeLeader(node); // leader again, in term 2
        // node-2 answers the old message: no, and I am in term 2
        node.handleAppendEntriesResponse("node-2", old, answer(2, false), 3);

        // the empty log + 2 noop entries
        assertEquals(2, node.createAppendEntries("node-2").orElseThrow().getPrevLogIndex());
    }

    @Test
    void aLateYesDoesNotMoveProgressBack() {
        RaftNode node = new RaftNode("node-1");
        becomeLeader(node);                       // leader in term 1
        node.createAppendEntries("node-2");       // node-2 starts at entry 2

        node.log().add(entry(2, 1));
        AppendEntriesRequest first = node.createAppendEntries("node-2").orElseThrow();    // carries entry 2

        node.log().add(entry(3, 1));
        node.log().add(entry(4, 1));
        AppendEntriesRequest second = node.createAppendEntries("node-2").orElseThrow();   // carries entries 2, 3, 4

        node.handleAppendEntriesResponse("node-2", second, answer(1, true), 3);
        node.handleAppendEntriesResponse("node-2", first, answer(1, true), 3);

        assertEquals(4, node.matchIndex().get("node-2"));
    }

    @Test
    void commitsAnOldEntryOnlyTogetherWithANewOne() {
        RaftNode node = nodeWithTerms(1);
        becomeLeader(node);
        becomeLeader(node);
        // node-2 says yes: it has entries 1 and 2, both from term 1
        AppendEntriesRequest upToEntry2 = AppendEntriesRequest.newBuilder()
                .setTerm(2)
                .setPrevLogIndex(2)
                .setPrevLogTerm(1)
                .build();
        node.handleAppendEntriesResponse("node-2", upToEntry2, answer(2, true), 3);
        assertEquals(0, node.commitIndex());

        // the next message carries the rest of the log
        AppendEntriesRequest next = node.createAppendEntries("node-2").orElseThrow();
        assertEquals(1, next.getEntriesCount());

        // node-2 says yes again
        node.handleAppendEntriesResponse("node-2", next, answer(2, true), 3);
        assertEquals(3, node.commitIndex());

        assertEquals(3, node.createAppendEntries("node-2").orElseThrow().getLeaderCommit());
    }

    private AppendEntriesRequest withCommit(long leaderCommit, AppendEntriesRequest request) {
        return request.toBuilder().setLeaderCommit(leaderCommit).build();
    }

    @Test
    void followerCommitsTheSmallerOfTheTwo() {
        RaftNode node = new RaftNode("node-1");

        // carries entries 1, 2 and 3. The leader has committed up to 2
        node.handleAppendEntries(withCommit(2, append(0, 0, entry(1, 3), entry(2, 3), entry(3, 3))), 0);
        assertEquals(2, node.commitIndex());

        // no entries, entry 3 comes before it. The leader has committed up to 5
        node.handleAppendEntries(withCommit(5, append(3, 3)), 0);
        assertEquals(3, node.commitIndex());
    }

    @Test
    void aLateMessageDoesNotMoveCommitIndexBack() {
        RaftNode node = nodeWithTerms(3, 3, 3);

        // the newer message
        node.handleAppendEntries(withCommit(3, append(3, 3)), 0);
        // the older message
        node.handleAppendEntries(withCommit(1, append(0, 0, entry(1, 3))), 0);
        assertEquals(3, node.commitIndex());
    }

    @Test
    void doesNotCommitAnEntryTheLeaderNeverConfirmed() {
        RaftNode node = nodeWithTerms(1, 1, 1);  // entry 3 is from an old leader

        node.handleAppendEntries(withCommit(3, append(2, 1)), 0);
        assertEquals(2, node.commitIndex());
    }
}