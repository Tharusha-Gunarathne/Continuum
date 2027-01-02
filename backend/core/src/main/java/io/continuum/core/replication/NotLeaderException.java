package io.continuum.core.replication;

import java.util.Optional;

/** Only the leader can run commands. The caller must send the request to the leader. */
public class NotLeaderException extends RuntimeException {

    private final Optional<String> leaderId;

    public NotLeaderException(Optional<String> leaderId) {
        super("this node is not the leader");
        this.leaderId = leaderId;
    }

    /** The leader that this node knows, or empty during an election. */
    public Optional<String> leaderId() {
        return leaderId;
    }
}
