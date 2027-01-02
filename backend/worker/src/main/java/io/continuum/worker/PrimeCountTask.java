package io.continuum.worker;

/** Payload "n". Counts the primes up to n with the Sieve of Eratosthenes. */
public class PrimeCountTask implements Task {

    private static final int LIMIT = 5_000_000;

    @Override
    public String run(String payload, long attempt) {
        int n = Integer.parseInt(payload);
        if (n < 0 || n > LIMIT) {
            throw new IllegalArgumentException("n must be 0 to " + LIMIT);
        }
        boolean[] composite = new boolean[n + 1];
        int count = 0;
        for (int i = 2; i <= n; i++) {
            if (composite[i]) {
                continue;
            }
            count++;
            for (long multiple = (long) i * i; multiple <= n; multiple += i) {
                composite[(int) multiple] = true;
            }
        }
        return Integer.toString(count);
    }
}
