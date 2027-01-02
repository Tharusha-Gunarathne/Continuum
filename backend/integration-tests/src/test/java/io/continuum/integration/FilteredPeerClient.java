package io.continuum.integration;

import io.continuum.core.consensus.Peer;
import io.continuum.core.fault.FaultFilter;
import io.continuum.protocol.v1.AppendEntriesRequest;
import io.continuum.protocol.v1.AppendEntriesResponse;
import io.continuum.protocol.v1.RequestVoteRequest;
import io.continuum.protocol.v1.RequestVoteResponse;
import io.continuum.scheduler.PeerClient;

/** A PeerClient that drops calls to blocked peers. Only for tests. */
class FilteredPeerClient extends PeerClient {

    private final String peerId;
    private final FaultFilter filter;

    FilteredPeerClient(Peer peer, FaultFilter filter) {
        super(peer);
        this.peerId = peer.id();
        this.filter = filter;
    }

    @Override
    public RequestVoteResponse requestVote(RequestVoteRequest request) {
        checkNotBlocked();
        return super.requestVote(request);
    }

    @Override
    public AppendEntriesResponse appendEntries(AppendEntriesRequest request) {
        checkNotBlocked();
        return super.appendEntries(request);
    }

    private void checkNotBlocked() {
        if (filter.isBlocked(peerId)) {
            throw new IllegalStateException("blocked: " + peerId);
        }
    }
}
