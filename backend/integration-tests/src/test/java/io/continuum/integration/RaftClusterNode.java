package io.continuum.integration;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.consensus.NodeConfig;
import io.continuum.core.consensus.Peer;
import io.continuum.core.consensus.RaftNode;
import io.continuum.core.consensus.Role;
import io.continuum.core.fault.FaultFilter;
import io.continuum.scheduler.PeerClient;
import io.continuum.scheduler.RaftLoop;
import io.continuum.scheduler.RaftServer;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/** Plugs the real Raft classes into LocalCluster. */
class RaftClusterNode implements ClusterNode {

    private final RaftServer server;
    private final RaftLoop loop;
    private final RaftNode node;

    RaftClusterNode(NodeConfig config, FaultFilter filter) {
        node = new RaftNode(config.id());
        Map<String, PeerClient> peers = new HashMap<>();
        for (Peer peer : config.peers()) {
            peers.put(peer.id(), new FilteredPeerClient(peer, filter));
        }
        server = new RaftServer(config.grpcPort(), node);
        loop = new RaftLoop(node, peers);
    }

    @Override
    public void start() throws Exception {
        server.start();
        loop.start();
    }

    @Override
    public void close() {
        loop.stop();
        server.stop();
    }

    // synchronized (node): the test thread then sees the values that the Raft threads wrote.
    @Override
    public ConsensusModule consensus() {
        return new ConsensusModule() {
            @Override
            public CompletableFuture<Long> propose(byte[] command) {
                return CompletableFuture.failedFuture(
                        new UnsupportedOperationException("RaftNode cannot propose yet"));
            }

            @Override
            public boolean isLeader() {
                synchronized (node) {
                    return node.role() == Role.LEADER;
                }
            }

            @Override
            public Optional<String> leaderId() {
                synchronized (node) {
                    return Optional.ofNullable(node.leaderId());
                }
            }

            @Override
            public long currentTerm() {
                synchronized (node) {
                    return node.currentTerm();
                }
            }

            @Override
            public long commitIndex() {
                return 0;
            }
        };
    }
}
