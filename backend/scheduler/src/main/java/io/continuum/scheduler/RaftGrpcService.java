package io.continuum.scheduler;

import io.continuum.core.consensus.RaftNode;
import io.continuum.protocol.v1.*;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public class RaftGrpcService extends RaftServiceGrpc.RaftServiceImplBase{
    private final RaftNode node;

    @Override
    public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responseObserver) {
        responseObserver.onNext(node.handleRequestVote(
                request,
                System.nanoTime()
        ));
        responseObserver.onCompleted();
    }

    @Override
    public void appendEntries(AppendEntriesRequest request, StreamObserver<AppendEntriesResponse> responseObserver) {
        responseObserver.onNext(node.handleAppendEntries(request, System.nanoTime()));
        responseObserver.onCompleted();
    }
}
