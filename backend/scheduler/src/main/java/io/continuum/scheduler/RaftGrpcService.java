package io.continuum.scheduler;

import io.continuum.protocol.v1.RaftServiceGrpc;
import io.continuum.protocol.v1.RequestVoteRequest;
import io.continuum.protocol.v1.RequestVoteResponse;
import io.grpc.stub.StreamObserver;

public class RaftGrpcService extends RaftServiceGrpc.RaftServiceImplBase{
    @Override
    public void requestVote(RequestVoteRequest request, StreamObserver<RequestVoteResponse> responseObserver) {
        RequestVoteResponse requestVoteResponse = RequestVoteResponse.newBuilder().
                setTerm(0).
                setVoteGranted(false).
                build();
        responseObserver.onNext(requestVoteResponse);
        responseObserver.onCompleted();
    }
}
