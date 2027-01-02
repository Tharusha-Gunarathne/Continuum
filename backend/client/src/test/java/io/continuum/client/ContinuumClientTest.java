package io.continuum.client;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class ContinuumClientTest {

    private final List<HttpServer> servers = new ArrayList<>();
    private final List<String> calls = new ArrayList<>();

    /** A fake scheduler node that always gives the same reply. */
    private URI node(String id, int status, String reply) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.createContext("/api/v1/jobs", exchange -> {
            synchronized (calls) {
                calls.add(id);
            }
            exchange.getRequestBody().readAllBytes();
            byte[] bytes = reply.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        servers.add(server);
        return URI.create("http://localhost:" + server.getAddress().getPort());
    }

    private static ContinuumClient client(Object... idsAndUris) {
        Map<String, URI> nodes = new LinkedHashMap<>();
        for (int i = 0; i < idsAndUris.length; i += 2) {
            nodes.put((String) idsAndUris[i], (URI) idsAndUris[i + 1]);
        }
        return new ContinuumClient(nodes, Duration.ofSeconds(2), millis -> { });
    }

    @AfterEach
    void stopServers() {
        servers.forEach(server -> server.stop(0));
    }

    @Test
    void followsTheLeaderHintAndRemembersTheLeader() throws Exception {
        ContinuumClient client = client(
                "n1", node("n1", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":\"n3\"}"),
                "n2", node("n2", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":\"n3\"}"),
                "n3", node("n3", 200, "{\"jobId\":\"job-1\"}"));

        assertEquals("n3", client.submit("r1", "hash", "abc").nodeId());
        client.submit("r2", "hash", "abc");

        assertEquals(List.of("n1", "n3", "n3"), calls);
    }

    @Test
    void skipsADeadNode() throws Exception {
        URI dead = node("n1", 200, "");
        servers.get(0).stop(0);

        ContinuumClient client = client("n1", dead, "n2", node("n2", 200, "{\"jobId\":\"job-1\"}"));

        assertEquals("job-1", client.submit("r1", "hash", "abc").jobId());
    }

    @Test
    void stopsAfterTenTriesWhenThereIsNoLeader() throws Exception {
        ContinuumClient client = client(
                "n1", node("n1", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":null}"),
                "n2", node("n2", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":\"n1\"}"));

        assertThrows(ContinuumClient.SubmitFailedException.class,
                () -> client.submit("r1", "hash", "abc"));
        assertEquals(10, calls.size());
    }

    @Test
    void doesNotTryOtherNodesForABadRequest() throws Exception {
        ContinuumClient client = client(
                "n1", node("n1", 400, "{}"),
                "n2", node("n2", 200, "{\"jobId\":\"job-1\"}"));

        assertThrows(ContinuumClient.SubmitFailedException.class,
                () -> client.submit("r1", "hash", "abc"));
        assertEquals(List.of("n1"), calls);
    }

    @Test
    void aRetryAfterATimeoutDoesNotCreateASecondJob() throws Exception {
        Map<String, String> jobs = new ConcurrentHashMap<>(); // requestId to jobId
        AtomicInteger requests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        server.setExecutor(Executors.newCachedThreadPool());
        server.createContext("/api/v1/jobs", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String requestId = body.split("\"")[3];
            String jobId = jobs.computeIfAbsent(requestId, id -> "job-" + (jobs.size() + 1));
            if (requests.incrementAndGet() == 1) {
                try {
                    Thread.sleep(1_500); // the job is saved, but the reply is too late
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            byte[] reply = ("{\"jobId\":\"" + jobId + "\"}").getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, reply.length);
            exchange.getResponseBody().write(reply);
            exchange.close();
        });
        server.start();
        servers.add(server);
        URI uri = URI.create("http://localhost:" + server.getAddress().getPort());
        ContinuumClient client = new ContinuumClient(Map.of("n1", uri), Duration.ofMillis(500), millis -> { });

        assertEquals("job-1", client.submit("r1", "hash", "abc").jobId());
        assertEquals(2, requests.get());
        assertEquals(1, jobs.size());
    }

    @Test
    void theWaitDoublesAndStopsGrowingAtTwoSeconds() {
        long first = ContinuumClient.waitMillis(1);
        long late = ContinuumClient.waitMillis(9);

        assertTrue(first >= 100 && first <= 120);
        assertTrue(late >= 2_000 && late <= 2_400);
    }
}
