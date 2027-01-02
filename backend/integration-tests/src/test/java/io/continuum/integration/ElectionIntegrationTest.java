package io.continuum.integration;

import io.continuum.core.consensus.ConsensusModule;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class ElectionIntegrationTest {

    private static final List<String> IDS = List.of("n1", "n2", "n3");

    private final Map<String, ConsensusModule> nodes = new HashMap<>();
    private LocalCluster cluster;

    @BeforeEach
    void startCluster() throws Exception {
        cluster = LocalCluster.start(3, (config, filter) -> {
            RaftClusterNode node = new RaftClusterNode(config, filter);
            nodes.put(config.id(), node.consensus());
            return node;
        });
    }

    @AfterEach
    void stopCluster() throws Exception {
        cluster.close();
    }

    /** Waits until the given nodes have exactly one leader and all have its term. */
    private String awaitOneLeader(List<String> ids) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() - deadline < 0) {
            List<String> leaders = ids.stream().filter(id -> nodes.get(id).isLeader()).toList();
            if (leaders.size() == 1) {
                long term = nodes.get(leaders.get(0)).currentTerm();
                if (ids.stream().allMatch(id -> nodes.get(id).currentTerm() == term)) {
                    return leaders.get(0);
                }
            }
            Thread.sleep(20); // poll interval, not a fixed wait
        }
        return fail("no single leader within 5 seconds among " + ids);
    }

    private static List<String> without(String id) {
        return IDS.stream().filter(other -> !other.equals(id)).toList();
    }

    @RepeatedTest(10)
    void threeNodesElectExactlyOneLeader() throws Exception {
        String leader = awaitOneLeader(IDS);

        assertEquals(List.of(leader), cluster.leaders());
    }

    @RepeatedTest(10)
    void aStoppedLeaderIsReplacedWithAHigherTerm() throws Exception {
        String first = awaitOneLeader(IDS);
        long firstTerm = nodes.get(first).currentTerm();

        cluster.stop(first);
        String second = awaitOneLeader(without(first));

        assertNotEquals(first, second);
        assertTrue(nodes.get(second).currentTerm() > firstTerm);
    }

    @RepeatedTest(10)
    void anIsolatedLeaderIsReplaced() throws Exception {
        String first = awaitOneLeader(IDS);
        long firstTerm = nodes.get(first).currentTerm();

        cluster.isolate(first);
        String second = awaitOneLeader(without(first));
        assertTrue(nodes.get(second).currentTerm() > firstTerm);

        cluster.healAll();
        awaitOneLeader(IDS); // the old leader steps down
    }
}
