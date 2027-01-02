package io.continuum.scheduler;

import io.continuum.core.consensus.RaftNode;
import io.continuum.core.consensus.Role;
import io.continuum.protocol.v1.RequestVoteRequest;
import lombok.RequiredArgsConstructor;

import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@RequiredArgsConstructor
public class RaftLoop {
    private final RaftNode node;
    private final Map<String, PeerClient> peers;
    private final ExecutorService calls = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();

    void sendHeartbeats() {
        peers.forEach((peerId, peer) -> {
                node.createAppendEntries(peerId).ifPresent(request -> {
                    calls.submit(() -> {
                        node.handleAppendEntriesResponse(peerId, request, peer.appendEntries(request), peers.size()+1);
                    });
                });
        });
    }

    void startElection() {
        RequestVoteRequest request = node.startElection(System.nanoTime());
        peers.forEach((peerId, peer) -> calls.submit(() ->
                node.handleVoteResponse(peerId, peer.requestVote(request), peers.size()+1)));
    }

    public void start() {
        node.resetElectionTimer(System.nanoTime());
        timer.scheduleAtFixedRate(this::tick, 50, 50, TimeUnit.MILLISECONDS);
    }

    private void tick() {
        if (node.electionTimedOut(System.nanoTime())) {
            startElection();
        }
        if(node.role()== Role.LEADER) node.resetElectionTimer(System.nanoTime());
        sendHeartbeats();
    }

    public void stop() {
        timer.shutdownNow();
        calls.shutdownNow();
    }
}