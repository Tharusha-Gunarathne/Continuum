package io.continuum.worker;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;

/** Payload "milliseconds:text", for example "2000:hello". Waits, then hashes the payload. */
public class HashTask implements Task {

    private static final long MAX_WAIT_MILLIS = 60_000;

    @Override
    public String run(String payload, long attempt) throws Exception {
        int colon = payload.indexOf(':');
        if (colon < 0) {
            throw new IllegalArgumentException("hash payload must be milliseconds:text");
        }
        long waitMillis = Long.parseLong(payload.substring(0, colon));
        if (waitMillis < 0 || waitMillis > MAX_WAIT_MILLIS) {
            throw new IllegalArgumentException("wait must be 0 to " + MAX_WAIT_MILLIS + " ms");
        }
        Thread.sleep(waitMillis);
        byte[] digest = MessageDigest.getInstance("SHA-256")
                .digest(payload.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(digest);
    }
}
