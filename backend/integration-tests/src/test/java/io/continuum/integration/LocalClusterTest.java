package io.continuum.integration;

import io.continuum.core.consensus.ConsensusModule;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class LocalClusterTest {

    /** Ids of the fake nodes that are running now. */
    private final Set<String> alive = new TreeSet<>();

    /** A fake node, not Raft: the running node with the smallest id is leader. */
    private final NodeFactory fake = (config, filter) -> new ClusterNode() {
        @Override
        public void start() {
            alive.add(config.id());
        }

        @Override
        public void close() {
            alive.remove(config.id());
        }

        @Override
        public ConsensusModule consensus() {
            return new ConsensusModule() {
                public CompletableFuture<Long> propose(byte[] command) {
                    return CompletableFuture.failedFuture(new UnsupportedOperationException());
                }
                public boolean isLeader() {
                    return alive.stream().findFirst().equals(Optional.of(config.id()));
                }
                public Optional<String> leaderId() {
                    return alive.stream().findFirst();
                }
                public long currentTerm() {
                    return 1;
                }
                public long commitIndex() {
                    return 0;
                }
            };
        }
    };

    @Test
    void startsThreeNodesAndCleansUpOnClose() throws Exception {
        Path dataDir;
        try (LocalCluster cluster = LocalCluster.start(3, fake)) {
            assertEquals(Set.of("n1", "n2", "n3"), alive);
            assertEquals(2, cluster.config("n1").peers().size());
            dataDir = Path.of(cluster.config("n1").dataDirectory());
            assertTrue(Files.isDirectory(dataDir));
        }
        assertTrue(alive.isEmpty());
        assertFalse(Files.exists(dataDir));
    }

    @Test
    void stopAndRestartKeepTheSameConfig() throws Exception {
        try (LocalCluster cluster = LocalCluster.start(3, fake)) {
            var before = cluster.config("n1");

            cluster.stop("n1");
            assertEquals(List.of("n2"), cluster.leaders());

            cluster.restart("n1");
            assertEquals(List.of("n1"), cluster.leaders());
            assertEquals(before, cluster.config("n1"));
        }
    }

    @Test
    void isolateBlocksBothDirectionsAndHealRemovesIt() throws Exception {
        try (LocalCluster cluster = LocalCluster.start(3, fake)) {
            cluster.isolate("n1");
            assertTrue(cluster.faultFilter("n1").isBlocked("n2"));
            assertTrue(cluster.faultFilter("n2").isBlocked("n1"));
            assertFalse(cluster.faultFilter("n2").isBlocked("n3"));

            cluster.healAll();
            assertTrue(cluster.faultFilter("n1").getBlockedPeers().isEmpty());
            assertTrue(cluster.faultFilter("n2").getBlockedPeers().isEmpty());
        }
    }

    @Test
    void awaitLeaderReturnsEmptyAfterTheTimeout() throws Exception {
        try (LocalCluster cluster = LocalCluster.start(1, fake)) {
            cluster.stop("n1");
            assertTrue(cluster.awaitLeader(Duration.ofMillis(100)).isEmpty());
        }
    }
}
