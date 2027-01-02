package io.continuum.scheduler;

import com.google.protobuf.ByteString;
import io.continuum.core.consensus.Peer;
import io.continuum.core.consensus.RaftNode;
import io.continuum.core.consensus.Role;
import io.continuum.protocol.v1.LogEntry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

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

    private void waitUntilAllCommitted(long index) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() - deadline < 0) {
            if (nodes.values().stream().allMatch(node -> node.commitIndex() == index)) {
                return;
            }
            Thread.sleep(20);
        }
        fail("not every node committed up to " + index + " within 5 seconds");
    }

    @Test
    void copiesAndCommits100EntriesOnEveryNode() throws Exception {
        for (Peer peer : cluster) {
            startNode(peer);
        }
        RaftNode leader = waitForLeader();
        waitUntilAllCommitted(1);

        synchronized (leader) {          // the heartbeats must not read the log while we add
            for (int i = 1; i <= 100; i++) {
                leader.log().add(LogEntry.newBuilder()
                        .setIndex(i+1)           // the next free index
                        .setTerm(leader.currentTerm())            // the term the leader is in now
                        .setCommand(ByteString.copyFromUtf8("entry " + i))
                        .build());
            }
        }

        waitUntilAllCommitted(101);

        for (RaftNode node : nodes.values()) {
            assertEquals(leader.log(), node.log());      // the same entries in the same order
        }
    }
}