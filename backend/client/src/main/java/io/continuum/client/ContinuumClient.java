package io.continuum.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Sends jobs to the scheduler cluster and finds the current leader. */
public final class ContinuumClient {

    public record SubmitResult(String jobId, String nodeId) {}

    public static class SubmitFailedException extends Exception {
        public SubmitFailedException(String message) {
            super(message);
        }
    }

    private static final Duration TIMEOUT = Duration.ofSeconds(2);
    private static final int MAX_TRIES = 10;
    private static final long FIRST_WAIT_MILLIS = 100;
    private static final long MAX_WAIT_MILLIS = 2_000;

    /** How the client waits between tries. Tests replace it. */
    interface Pause {
        void millis(long millis) throws InterruptedException;
    }

    private final Map<String, URI> nodes;
    private final Duration timeout;
    private final Pause pause;
    private final HttpClient http;
    private volatile String lastLeader;

    /** @param nodes node ID to base address, for example n1 to http://localhost:8081 */
    public ContinuumClient(Map<String, URI> nodes) {
        this(nodes, TIMEOUT, Thread::sleep);
    }

    ContinuumClient(Map<String, URI> nodes, Duration timeout, Pause pause) {
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalArgumentException("at least one node is required");
        }
        this.nodes = new LinkedHashMap<>(nodes);
        this.timeout = timeout;
        this.pause = pause;
        this.http = HttpClient.newBuilder().connectTimeout(timeout).build();
    }

    /** Tries up to 10 times. Every try sends the same requestId, so a retry makes no second job. */
    public SubmitResult submit(String requestId, String type, String payload)
            throws SubmitFailedException, InterruptedException {
        String body = "{\"requestId\":" + quote(requestId)
                + ",\"type\":" + quote(type)
                + ",\"payload\":" + quote(payload) + "}";

        Set<String> untried = new LinkedHashSet<>(nodes.keySet());
        List<String> failures = new ArrayList<>();
        String target = lastLeader != null ? lastLeader : untried.iterator().next();

        for (int attempt = 1; attempt <= MAX_TRIES; attempt++) {
            if (attempt > 1) {
                pause.millis(waitMillis(attempt - 1));
            }
            untried.remove(target);
            String hint = null;
            try {
                HttpResponse<String> response = send(target, body);
                int status = response.statusCode();
                if (status / 100 == 2) {
                    String jobId = field(response.body(), "jobId").orElseThrow(
                            () -> new SubmitFailedException("reply has no jobId"));
                    lastLeader = target;
                    return new SubmitResult(jobId, target);
                }
                // 421 and 503: not the leader or not ready. 504: the command timed out.
                if (status != 421 && status != 503 && status != 504) {
                    throw new SubmitFailedException("rejected by " + target + ": HTTP " + status);
                }
                hint = field(response.body(), "leaderId").orElse(null);
                failures.add(target + ": HTTP " + status);
            } catch (IOException e) {
                failures.add(target + ": " + e.getClass().getSimpleName());
            }

            if (untried.isEmpty()) {
                untried.addAll(nodes.keySet()); // every node was tried: start a new round
            }
            target = hint != null && untried.contains(hint) ? hint : untried.iterator().next();
        }

        lastLeader = null;
        throw new SubmitFailedException("no reply after " + MAX_TRIES + " tries, so it is unknown if job "
                + requestId + " was saved " + failures);
    }

    /** 100, 200, 400 ms and so on up to 2 s, plus up to 20% random time. */
    static long waitMillis(int retry) {
        long base = Math.min(FIRST_WAIT_MILLIS << (retry - 1), MAX_WAIT_MILLIS);
        return base + ThreadLocalRandom.current().nextLong(base / 5 + 1);
    }

    private HttpResponse<String> send(String nodeId, String body) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(nodes.get(nodeId).resolve("/api/v1/jobs"))
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        return http.send(request, HttpResponse.BodyHandlers.ofString());
    }

    /** Reads one simple string field, such as an ID, from a JSON reply. */
    private static Optional<String> field(String json, String name) {
        Matcher matcher = Pattern.compile("\"" + name + "\"\\s*:\\s*\"([^\"\\\\]*)\"").matcher(json);
        return matcher.find() ? Optional.of(matcher.group(1)) : Optional.empty();
    }

    /** Writes a Java string as a JSON string. */
    private static String quote(String value) {
        StringBuilder out = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            if (c == '"' || c == '\\') {
                out.append('\\').append(c);
            } else if (c < 0x20) {
                out.append(String.format("\\u%04x", (int) c));
            } else {
                out.append(c);
            }
        }
        return out.append('"').toString();
    }
}
