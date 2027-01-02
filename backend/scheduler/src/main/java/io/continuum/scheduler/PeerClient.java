package io.continuum.scheduler;

import io.continuum.core.consensus.Peer;
import io.continuum.protocol.v1.*;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;

import java.util.concurrent.TimeUnit;

public class PeerClient {
    private final RaftServiceGrpc.RaftServiceBlockingStub stub;

    public PeerClient(Peer peer) {
        ManagedChannel channel = Grpc.newChannelBuilderForAddress(
                peer.host(), peer.port(), InsecureChannelCredentials.create())
                .build();
        this.stub = RaftServiceGrpc.newBlockingStub(channel);
    }

    public RequestVoteResponse requestVote(RequestVoteRequest request) {
        return stub.withDeadlineAfter(100, TimeUnit.MILLISECONDS).
                requestVote(request);
    }

    public AppendEntriesResponse appendEntries(AppendEntriesRequest request) {
        return stub.withDeadlineAfter(100, TimeUnit.MILLISECONDS)
                .appendEntries(request);
    }
}
