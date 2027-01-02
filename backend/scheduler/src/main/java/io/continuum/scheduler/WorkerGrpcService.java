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
import io.continuum.protocol.v1.CompleteJob;
import io.continuum.protocol.v1.CompleteJobRequest;
import io.continuum.protocol.v1.CompleteJobResponse;
import io.continuum.protocol.v1.FailJob;
import io.continuum.protocol.v1.FailJobRequest;
import io.continuum.protocol.v1.FailJobResponse;
import io.continuum.protocol.v1.HeartbeatRequest;
import io.continuum.protocol.v1.HeartbeatResponse;
import io.continuum.protocol.v1.ReplyStatus;
import io.continuum.protocol.v1.WorkerServiceGrpc;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.function.Function;
import java.util.function.Supplier;

/** Answers worker calls. Only the leader gives out jobs. */
public class WorkerGrpcService extends WorkerServiceGrpc.WorkerServiceImplBase {

    private final ConsensusModule consensus;
    private final CommandRunner commands;
    private final Supplier<Optional<Job>> nextQueuedJob;
    private final long leaseMillis;
    private final LeaseManager leases;

    public WorkerGrpcService(ConsensusModule consensus, CommandRunner commands,
                             Supplier<Optional<Job>> nextQueuedJob, long leaseMillis,
                             LeaseManager leases) {
        this.consensus = consensus;
        this.commands = commands;
        this.nextQueuedJob = nextQueuedJob;
        this.leaseMillis = leaseMillis;
        this.leases = leases;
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

    @Override
    public void completeJob(CompleteJobRequest request, StreamObserver<CompleteJobResponse> observer) {
        Command command = Command.newBuilder()
                .setCompleteJob(CompleteJob.newBuilder()
                        .setJobId(request.getJobId())
                        .setFencingToken(request.getFencingToken())
                        .setResult(request.getResult()))
                .build();
        finish(command, observer, status -> CompleteJobResponse.newBuilder()
                .setStatus(status)
                .setLeaderHint(leaderHint(status))
                .build());
    }

    @Override
    public void failJob(FailJobRequest request, StreamObserver<FailJobResponse> observer) {
        Command command = Command.newBuilder()
                .setFailJob(FailJob.newBuilder()
                        .setJobId(request.getJobId())
                        .setFencingToken(request.getFencingToken())
                        .setReason(request.getReason()))
                .build();
        finish(command, observer, status -> FailJobResponse.newBuilder()
                .setStatus(status)
                .setLeaderHint(leaderHint(status))
                .build());
    }

    // A heartbeat does not go through Raft. It only renews leases in the leader's memory.
    @Override
    public void heartbeat(HeartbeatRequest request, StreamObserver<HeartbeatResponse> observer) {
        ReplyStatus status = consensus.isLeader() ? ReplyStatus.OK : ReplyStatus.NOT_LEADER;
        if (status == ReplyStatus.OK) {
            request.getRunningJobsList().forEach(job ->
                    leases.heartbeat(request.getWorkerId(), job.getJobId(), job.getFencingToken()));
        }
        observer.onNext(HeartbeatResponse.newBuilder()
                .setStatus(status)
                .setLeaderHint(leaderHint(status))
                .build());
        observer.onCompleted();
    }

    /** Commits a result, then replies with what the state machine decided. */
    private <R> void finish(Command command, StreamObserver<R> observer, Function<ReplyStatus, R> response) {
        if (!consensus.isLeader()) {
            send(observer, response.apply(ReplyStatus.NOT_LEADER));
            return;
        }
        commands.run(command).whenComplete((result, failure) -> {
            if (failure == null) {
                send(observer, response.apply(switch (result.status()) {
                    case OK -> ReplyStatus.OK;
                    case JOB_NOT_FOUND -> ReplyStatus.JOB_NOT_FOUND;
                    default -> ReplyStatus.STALE_TOKEN;
                }));
                return;
            }
            Throwable cause = failure instanceof CompletionException ? failure.getCause() : failure;
            if (cause instanceof NotLeaderException) {
                send(observer, response.apply(ReplyStatus.NOT_LEADER));
            } else {
                observer.onError(Status.UNAVAILABLE.withDescription("result was not committed")
                        .asRuntimeException());
            }
        });
    }

    private String leaderHint(ReplyStatus status) {
        return status == ReplyStatus.NOT_LEADER ? consensus.leaderId().orElse("") : "";
    }

    private static <R> void send(StreamObserver<R> observer, R response) {
        observer.onNext(response);
        observer.onCompleted();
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
