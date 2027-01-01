package io.continuum.scheduler;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyResult;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.Job;
import io.continuum.core.replication.NotLeaderException;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.ClaimJobRequest;
import io.continuum.protocol.v1.ClaimJobResponse;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.ReplyStatus;
import io.continuum.protocol.v1.WorkerServiceGrpc;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;

/** Answers worker calls. Only the leader gives out jobs. */
public class WorkerGrpcService extends WorkerServiceGrpc.WorkerServiceImplBase {

    private final ConsensusModule consensus;
    private final CommandRunner commands;
    private final Supplier<Optional<Job>> nextQueuedJob;
    private final long leaseMillis;

    public WorkerGrpcService(ConsensusModule consensus, CommandRunner commands,
                             Supplier<Optional<Job>> nextQueuedJob, long leaseMillis) {
        this.consensus = consensus;
        this.commands = commands;
        this.nextQueuedJob = nextQueuedJob;
        this.leaseMillis = leaseMillis;
    }

    @Override
    public void claimJob(ClaimJobRequest request, StreamObserver<ClaimJobResponse> observer) {
        if (request.getWorkerId().isBlank()) {
            observer.onError(Status.INVALID_ARGUMENT.withDescription("worker_id is required")
                    .asRuntimeException());
            return;
        }
        if (!consensus.isLeader()) {
            reply(observer, notLeader());
            return;
        }
        Optional<Job> next = nextQueuedJob.get();
        if (next.isEmpty()) {
            reply(observer, noJob());
            return;
        }

        Job job = next.get();
        Command claim = Command.newBuilder()
                .setClaimJob(ClaimJob.newBuilder()
                        .setJobId(job.jobId())
                        .setWorkerId(request.getWorkerId())
                        .setLeaseMillis(leaseMillis))
                .build();

        // The reply is sent only after the claim is committed and applied.
        commands.run(claim).whenComplete((result, failure) -> {
            if (failure != null) {
                Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
                if (cause instanceof NotLeaderException) {
                    reply(observer, notLeader());
                } else {
                    observer.onError(Status.UNAVAILABLE.withDescription("claim was not committed")
                            .asRuntimeException());
                }
            } else if (result.status() != ApplyResult.Status.OK) {
                // Another worker claimed this job first.
                reply(observer, noJob());
            } else {
                reply(observer, ClaimJobResponse.newBuilder()
                        .setStatus(ReplyStatus.OK)
                        .setJobId(job.jobId())
                        .setType(job.type())
                        .setPayload(job.payload())
                        .setFencingToken(result.fencingToken())
                        .setLeaseMillis(leaseMillis)
                        .build());
            }
        });
    }

    private ClaimJobResponse notLeader() {
        return ClaimJobResponse.newBuilder()
                .setStatus(ReplyStatus.NOT_LEADER)
                .setLeaderHint(consensus.leaderId().orElse(""))
                .build();
    }

    private static ClaimJobResponse noJob() {
        return ClaimJobResponse.newBuilder().setStatus(ReplyStatus.NO_JOB).build();
    }

    private static void reply(StreamObserver<ClaimJobResponse> observer, ClaimJobResponse response) {
        observer.onNext(response);
        observer.onCompleted();
    }
}
