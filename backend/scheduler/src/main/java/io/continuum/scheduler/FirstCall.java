package io.continuum.scheduler;

import io.continuum.core.consensus.Peer;
import io.continuum.core.consensus.RaftNode;
import io.continuum.protocol.v1.RequestVoteRequest;

import java.io.IOException;

public class FirstCall {
    public static void main(String[] args) throws IOException {
        RaftServer server = new RaftServer(9092, new RaftNode("node-2"));
        server.start();

        Peer node2 = new Peer("node-2", "localhost", 9092);
        PeerClient client = new PeerClient(node2);

        RequestVoteRequest request = RequestVoteRequest.newBuilder()
                .setTerm(1)
                .setCandidateId("node-1")
                .build();

        System.out.println("Vote granted: " + client.requestVote(request).getVoteGranted());
    }
}
