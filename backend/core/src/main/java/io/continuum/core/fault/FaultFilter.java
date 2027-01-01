
package io.continuum.core.fault;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class FaultFilter {

    private final Set<String> blockedPeers =
            ConcurrentHashMap.newKeySet();

    public void block(Set<String> peers) {
        blockedPeers.clear();
        blockedPeers.addAll(peers);
    }

    public void heal() {
        blockedPeers.clear();
    }

    public boolean isBlocked(String peerId) {
        return blockedPeers.contains(peerId);
    }

    public Set<String> getBlockedPeers() {
    return Set.copyOf(blockedPeers);
    }
}
