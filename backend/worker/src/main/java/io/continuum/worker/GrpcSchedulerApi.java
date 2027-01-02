package io.continuum.worker;

import io.continuum.protocol.v1.ClaimJobRequest;
import io.continuum.protocol.v1.ClaimJobResponse;
import io.continuum.protocol.v1.CompleteJobRequest;
import io.continuum.protocol.v1.CompleteJobResponse;
import io.continuum.protocol.v1.FailJobRequest;
import io.continuum.protocol.v1.FailJobResponse;
import io.continuum.protocol.v1.HeartbeatRequest;
import io.continuum.protocol.v1.HeartbeatResponse;
import io.continuum.protocol.v1.WorkerServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;

import java.util.concurrent.TimeUnit;

/** Talks to one scheduler over gRPC. Every call has a deadline. */
public class GrpcSchedulerApi implements SchedulerApi, AutoCloseable {

    private final ManagedChannel channel;
    private final WorkerServiceGrpc.WorkerServiceBlockingStub stub;

    public GrpcSchedulerApi(String address) {
        channel = ManagedChannelBuilder.forTarget(address).usePlaintext().build();
        stub = WorkerServiceGrpc.newBlockingStub(channel);
    }

    @Override
    public ClaimJobResponse claim(ClaimJobRequest request) {
        return stub.withDeadlineAfter(4, TimeUnit.SECONDS).claimJob(request);
    }

    @Override
    public CompleteJobResponse complete(CompleteJobRequest request) {
        return stub.withDeadlineAfter(4, TimeUnit.SECONDS).completeJob(request);
    }

    @Override
    public FailJobResponse fail(FailJobRequest request) {
        return stub.withDeadlineAfter(4, TimeUnit.SECONDS).failJob(request);
    }

    @Override
    public HeartbeatResponse heartbeat(HeartbeatRequest request) {
        return stub.withDeadlineAfter(1, TimeUnit.SECONDS).heartbeat(request);
    }

    @Override
    public void close() {
        channel.shutdownNow();
    }
}
