package io.continuum.scheduler;

import io.continuum.core.consensus.RaftNode;
import io.continuum.protocol.v1.RequestVoteRequest;
import lombok.RequiredArgsConstructor;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@RequiredArgsConstructor
public class RaftLoop {
    private final RaftNode node;
    private final Map<String, PeerClient> peers;
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();

    void sendHeartbeats() {
        node.createHeartbeat().ifPresent(heartbeat -> {
            for (PeerClient peer : peers.values()) {
                calls.submit(() -> node.observeTerm(peer.appendEntries(heartbeat).getTerm()));
            }
        });
    }

    void startElection() {
        RequestVoteRequest request = node.startElection(System.nanoTime());
        peers.forEach((peerId, peer) -> calls.submit(() ->
                node.handleVoteResponse(peerId, peer.requestVote(request), peers.size()+1)));
    }
}