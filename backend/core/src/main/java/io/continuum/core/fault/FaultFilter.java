package io.continuum.core.fault;

import java.util.Set;

public class FaultFilter {

    // An immutable set that is replaced in one step, so no call sees a half-updated set.
    private volatile Set<String> blockedPeers = Set.of();

    public void block(Set<String> peers) {
        blockedPeers = Set.copyOf(peers);
    }

    public void heal() {
        blockedPeers = Set.of();
    }

    public boolean isBlocked(String peerId) {
        return blockedPeers.contains(peerId);
    }

    public Set<String> getBlockedPeers() {
        return blockedPeers;
    }
}
