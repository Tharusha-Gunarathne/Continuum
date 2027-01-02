package io.continuum.scheduler;

import io.continuum.core.consensus.RaftNode;
import io.continuum.core.consensus.Role;
import io.continuum.protocol.v1.RequestVoteResponse;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class RaftLoopTest {
    @Test
    void anOldLeaderWaitsBeforeANewElection() throws Exception {
        RaftNode node = new RaftNode("node-1");
        node.startElection(System.nanoTime());
        node.handleVoteResponse("node-2",
                RequestVoteResponse.newBuilder().setTerm(1).setVoteGranted(true).build(), 3);

        RaftLoop loop = new RaftLoop(node, Map.of());
        loop.start();
        try {
            Thread.sleep(500);
            assertEquals(Role.LEADER, node.role());          // nobody disturbed it

            node.observeTerm(5);                      // it learns of a higher term
            assertEquals(Role.FOLLOWER, node.role());

            assertFalse(node.electionTimedOut(System.nanoTime()));   // should its alarm ring now?
        } finally {
            loop.stop();
        }
    }
}