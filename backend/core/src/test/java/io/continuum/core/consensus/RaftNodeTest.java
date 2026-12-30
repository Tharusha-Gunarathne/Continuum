package io.continuum.core.consensus;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.assertEquals;

class RaftNodeTest {
    @Test
    void higherTermIsTakenAndLowerTermIsIgnored() {
        RaftNode node = new RaftNode();

        node.observeTerm(5);
        assertEquals(5, node.currentTerm());

        node.observeTerm(3);
        assertEquals(5, node.currentTerm());
    }
}