package io.continuum.core.fault;

import java.util.Set;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FaultFilterTest {

        @Test
        void blockShouldMarkPeersAsBlocked() {
            FaultFilter filter = new FaultFilter();

            filter.block(Set.of("n2", "n3"));

            assertTrue(filter.isBlocked("n2"));
            assertTrue(filter.isBlocked("n3"));
            assertFalse(filter.isBlocked("n1"));
            assertEquals(Set.of("n2", "n3"), filter.getBlockedPeers());
        }

        @Test
        void healShouldClearBlockedPeers() {
            FaultFilter filter = new FaultFilter();
            filter.block(Set.of("n2"));

            filter.heal();

            assertFalse(filter.isBlocked("n2"));
            assertTrue(filter.getBlockedPeers().isEmpty());
    }
}