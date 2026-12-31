package io.continuum.scheduler;

import io.continuum.core.consensus.Peer;
import io.continuum.core.consensus.RaftNode;
import io.continuum.core.consensus.Role;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class ElectionTest {
    private final List<Peer> cluster = List.of(
            new Peer("node-1", "localhost", 9191),
            new Peer("node-2", "localhost", 9192),
            new Peer("node-3", "localhost", 9193));

    private final Map<String, RaftNode> nodes = new HashMap<>();
    private final Map<String, RaftServer> servers = new HashMap<>();
    private final Map<String, RaftLoop> loops = new HashMap<>();

    private void startNode(Peer me) throws IOException {
        RaftNode node = new RaftNode(me.id());

        Map<String, PeerClient> others = new HashMap<>();
        for (Peer peer : cluster) {
            if (!peer.id().equals(me.id())) {
                others.put(peer.id(), new PeerClient(peer));
            }
        }

        RaftServer server = new RaftServer(me.port(), node);
        RaftLoop loop = new RaftLoop(node, others);
        server.start();
        loop.start();

        nodes.put(me.id(), node);
        servers.put(me.id(), server);
        loops.put(me.id(), loop);
    }

    private void stopNode(String id) {
        loops.remove(id).stop();
        servers.remove(id).stop();
        nodes.remove(id);
    }

    @AfterEach
    void stopAll() {
        List.copyOf(loops.keySet()).forEach(this::stopNode);
    }

    private RaftNode waitForLeader() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() - deadline < 0) {
            List<RaftNode> leaders = nodes.values().stream()
                    .filter(node -> node.role() == Role.LEADER)
                    .toList();
            if (leaders.size() == 1) {
                return leaders.getFirst();
            }
            Thread.sleep(20);
        }
        return fail("no single leader within 5 seconds");
    }

    /**
     * @throws Exception
     */
    @Test
    void electsANewLeaderWhenTheLeaderStops() throws Exception {
        for (Peer peer : cluster) {
            startNode(peer);
        }

        RaftNode first = waitForLeader();
        long firstTerm = first.currentTerm();

        stopNode(first.id());

        RaftNode second = waitForLeader();
        assertTrue(second.currentTerm() > firstTerm);
    }
}