package io.continuum.worker;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class TasksTest {

    @Test
    void hashGivesTheSameSha256EveryTime() throws Exception {
        Task hash = Tasks.forType("hash");

        String first = hash.run("0:hello", 1);

        assertEquals(64, first.length());
        assertEquals(first, hash.run("0:hello", 2));
        assertNotEquals(first, hash.run("0:other", 1));
    }

    @Test
    void primeCountGivesKnownAnswers() throws Exception {
        Task primes = Tasks.forType("prime-count");

        assertEquals("0", primes.run("1", 1));
        assertEquals("4", primes.run("10", 1));
        assertEquals("348513", primes.run("5000000", 1));
        assertThrows(IllegalArgumentException.class, () -> primes.run("5000001", 1));
    }

    @Test
    void flakyFailsKTimesThenSucceeds() throws Exception {
        Task flaky = Tasks.forType("flaky");

        assertThrows(IllegalStateException.class, () -> flaky.run("2", 1));
        assertThrows(IllegalStateException.class, () -> flaky.run("2", 2));
        assertEquals("succeeded on attempt 3", flaky.run("2", 3));
    }

    @Test
    void rejectsAnUnknownType() {
        var error = assertThrows(IllegalArgumentException.class, () -> Tasks.forType("email"));
        assertTrue(error.getMessage().contains("email"));
    }
}
