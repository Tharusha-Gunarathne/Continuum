package io.continuum.integration;

import io.continuum.core.consensus.NodeConfig;
import io.continuum.core.consensus.Peer;
import io.continuum.core.fault.FaultFilter;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

/** Starts N scheduler nodes inside one JVM, for tests. */
public final class LocalCluster implements AutoCloseable {

    private final NodeFactory factory;
    private final Path baseDir;
    private final Map<String, NodeConfig> configs = new LinkedHashMap<>();
    private final Map<String, FaultFilter> filters = new LinkedHashMap<>();
    private final Map<String, ClusterNode> running = new LinkedHashMap<>();

    private LocalCluster(NodeFactory factory, Path baseDir) {
        this.factory = factory;
        this.baseDir = baseDir;
    }

    public static LocalCluster start(int size, NodeFactory factory) throws Exception {
        LocalCluster cluster = new LocalCluster(factory, Files.createTempDirectory("continuum-"));
        try {
            cluster.configure(size);
            for (String id : cluster.configs.keySet()) {
                cluster.startNode(id);
            }
            return cluster;
        } catch (Exception e) {
            cluster.close();
            throw e;
        }
    }

    private void configure(int size) throws IOException {
        List<Integer> ports = freePorts(size);
        for (int i = 0; i < size; i++) {
            String id = "n" + (i + 1);
            List<Peer> peers = new ArrayList<>();
            for (int j = 0; j < size; j++) {
                if (j != i) {
                    peers.add(new Peer("n" + (j + 1), "localhost", ports.get(j)));
                }
            }
            Path dataDir = Files.createDirectory(baseDir.resolve(id));
            configs.put(id, new NodeConfig(id, ports.get(i), dataDir.toString(), List.copyOf(peers)));
            filters.put(id, new FaultFilter());
        }
    }

    // All sockets stay open until every port is chosen, so no port is given twice.
    private static List<Integer> freePorts(int count) throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        try {
            List<Integer> ports = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                ServerSocket socket = new ServerSocket(0);
                sockets.add(socket);
                ports.add(socket.getLocalPort());
            }
            return ports;
        } finally {
            for (ServerSocket socket : sockets) {
                socket.close();
            }
        }
    }

    private void startNode(String id) throws Exception {
        ClusterNode node = factory.create(configs.get(id), filters.get(id));
        running.put(id, node);
        node.start();
    }

    public synchronized void stop(String id) {
        requireKnown(id);
        ClusterNode node = running.remove(id);
        if (node != null) {
            node.close();
        }
    }

    /** Starts a stopped node again with the same port and data folder. */
    public synchronized void restart(String id) throws Exception {
        requireKnown(id);
        stop(id);
        startNode(id);
    }

    /** Cuts the node off in both directions. */
    public synchronized void isolate(String id) {
        requireKnown(id);
        Set<String> others = new HashSet<>(configs.keySet());
        others.remove(id);
        filters.get(id).block(others);
        for (String other : others) {
            Set<String> blocked = new HashSet<>(filters.get(other).getBlockedPeers());
            blocked.add(id);
            filters.get(other).block(blocked);
        }
    }

    public synchronized void healAll() {
        filters.values().forEach(FaultFilter::heal);
    }

    /** Ids of all running nodes that say they are leader. */
    public synchronized List<String> leaders() {
        return running.entrySet().stream()
                .filter(entry -> entry.getValue().consensus().isLeader())
                .map(Map.Entry::getKey)
                .toList();
    }

    /** The leader with the highest term. A cut-off old leader has a lower term. */
    public synchronized Optional<String> leader() {
        return leaders().stream()
                .max(Comparator.comparingLong(id -> running.get(id).consensus().currentTerm()));
    }

    /** Checks every 20 ms until there is a leader or the time is over. */
    public Optional<String> awaitLeader(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (true) {
            Optional<String> leader = leader();
            if (leader.isPresent() || System.nanoTime() - deadline >= 0) {
                return leader;
            }
            Thread.sleep(20);
        }
    }

    public synchronized NodeConfig config(String id) {
        requireKnown(id);
        return configs.get(id);
    }

    public synchronized FaultFilter faultFilter(String id) {
        requireKnown(id);
        return filters.get(id);
    }

    private void requireKnown(String id) {
        if (!configs.containsKey(id)) {
            throw new IllegalArgumentException("unknown node " + id);
        }
    }

    @Override
    public synchronized void close() throws IOException {
        running.values().forEach(ClusterNode::close);
        running.clear();
        try (Stream<Path> paths = Files.walk(baseDir)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.delete(path);
            }
        }
    }
}
