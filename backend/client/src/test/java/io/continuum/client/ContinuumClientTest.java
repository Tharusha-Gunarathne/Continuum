package io.continuum.client;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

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
        return new ContinuumClient(nodes);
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
    void stopsAfterOnePassWhenThereIsNoLeader() throws Exception {
        ContinuumClient client = client(
                "n1", node("n1", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":null}"),
                "n2", node("n2", 503, "{\"error\":\"NOT_LEADER\",\"leaderId\":\"n1\"}"));

        assertThrows(ContinuumClient.SubmitFailedException.class,
                () -> client.submit("r1", "hash", "abc"));
        assertEquals(List.of("n1", "n2"), calls);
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
}
