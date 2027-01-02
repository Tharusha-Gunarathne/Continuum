package io.continuum.worker;

/** Payload "k". Fails on the first k attempts, then succeeds. */
public class FlakyTask implements Task {

    @Override
    public String run(String payload, long attempt) {
        int failures = Integer.parseInt(payload);
        if (attempt <= failures) {
            throw new IllegalStateException("planned failure on attempt " + attempt);
        }
        return "succeeded on attempt " + attempt;
    }
}
