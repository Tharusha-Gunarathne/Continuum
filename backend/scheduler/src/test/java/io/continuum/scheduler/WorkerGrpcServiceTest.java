package io.continuum.scheduler;

import com.google.protobuf.ByteString;
import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyLoop;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.InMemoryLogStore;
import io.continuum.core.replication.Job;
import io.continuum.core.replication.JobState;
import io.continuum.core.replication.JobStateMachine;
import io.continuum.protocol.v1.ClaimJobRequest;
import io.continuum.protocol.v1.ClaimJobResponse;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.CompleteJobRequest;
import io.continuum.protocol.v1.CompleteJobResponse;
import io.continuum.protocol.v1.FailJobRequest;
import io.continuum.protocol.v1.FailJobResponse;
import io.continuum.protocol.v1.HeartbeatRequest;
import io.continuum.protocol.v1.HeartbeatResponse;
import io.continuum.protocol.v1.RunningJob;
import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.ReplyStatus;
import io.continuum.protocol.v1.SubmitJob;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WorkerGrpcServiceTest {

    /** A fake, not Raft: every proposed command is committed at once. */
    private static class FakeConsensus implements ConsensusModule {
        final InMemoryLogStore log = new InMemoryLogStore();
        volatile boolean leader = true;
        volatile long commitIndex;

        @Override
        public synchronized CompletableFuture<Long> propose(byte[] command) {
            long index = log.lastIndex() + 1;
            log.append(List.of(LogEntry.newBuilder()
                    .setIndex(index).setTerm(1).setCommand(ByteString.copyFrom(command)).build()));
            commitIndex = index;
            return CompletableFuture.completedFuture(index);
        }

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of(leader ? "node-1" : "node-2");
        }

        @Override
        public long currentTerm() {
            return 1;
        }

        @Override
        public long commitIndex() {
            return commitIndex;
        }
    }

    @TempDir
    Path directory;

    private final FakeConsensus consensus = new FakeConsensus();
    private JobStateMachine machine;
    private ApplyLoop loop;
    private CommandRunner commands;
    private WorkerGrpcService service;
    private LeaseManager leases;
    private long nowNanos;

    @BeforeEach
    void open() {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
        loop = new ApplyLoop(consensus, consensus.log, machine);
        loop.start();
        commands = new CommandRunner(consensus, loop, Duration.ofSeconds(5));
        leases = new LeaseManager(consensus, commands,
                () -> machine.newestJobs(Integer.MAX_VALUE).stream()
                        .filter(job -> job.state() == JobState.RUNNING)
                        .toList(),
                10_000, () -> nowNanos, () -> 123L);
        service = new WorkerGrpcService(consensus, commands, machine::oldestQueued, 10_000, leases);
    }

    @AfterEach
    void close() {
        loop.close();
        machine.close();
    }

    private void submit(String jobId) throws Exception {
        commands.run(Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId("request-" + jobId).setJobId(jobId).setType("hash").setPayload("abc"))
                .build()).get(5, TimeUnit.SECONDS);
    }

    /** Makes one call and waits for its reply. */
    private <R> R call(Consumer<StreamObserver<R>> method) throws Exception {
        CompletableFuture<R> reply = new CompletableFuture<>();
        method.accept(new StreamObserver<R>() {
            @Override
            public void onNext(R value) {
                reply.complete(value);
            }

            @Override
            public void onError(Throwable error) {
                reply.completeExceptionally(error);
            }

            @Override
            public void onCompleted() {
            }
        });
        return reply.get(5, TimeUnit.SECONDS);
    }

    private ClaimJobResponse claim(String workerId) throws Exception {
        return this.<ClaimJobResponse>call(observer -> service.claimJob(
                ClaimJobRequest.newBuilder().setWorkerId(workerId).build(), observer));
    }

    private ReplyStatus complete(String jobId, long token) throws Exception {
        return this.<CompleteJobResponse>call(observer -> service.completeJob(CompleteJobRequest.newBuilder()
                .setJobId(jobId).setFencingToken(token).setResult("done").build(), observer)).getStatus();
    }

    @Test
    void aFollowerRepliesNotLeaderWithAHint() throws Exception {
        consensus.leader = false;

        ClaimJobResponse reply = claim("worker-1");

        assertEquals(ReplyStatus.NOT_LEADER, reply.getStatus());
        assertEquals("node-2", reply.getLeaderHint());
    }

    @Test
    void repliesNoJobWhenNothingIsQueued() throws Exception {
        assertEquals(ReplyStatus.NO_JOB, claim("worker-1").getStatus());
    }

    @Test
    void givesTheOldestJobWithAFencingToken() throws Exception {
        submit("job-1");
        submit("job-2");

        ClaimJobResponse reply = claim("worker-1");

        assertEquals(ReplyStatus.OK, reply.getStatus());
        assertEquals("job-1", reply.getJobId());
        assertEquals(1, reply.getFencingToken());
        assertEquals("worker-1", machine.job("job-1").map(Job::workerId).orElseThrow());
        assertEquals("job-2", claim("worker-2").getJobId());
    }

    @Test
    void completesAJobAndRejectsAWrongToken() throws Exception {
        submit("job-1");
        claim("worker-1");

        assertEquals(ReplyStatus.STALE_TOKEN, complete("job-1", 2));
        assertEquals(ReplyStatus.OK, complete("job-1", 1));
        assertEquals(JobState.COMPLETED, machine.job("job-1").orElseThrow().state());
        assertEquals(ReplyStatus.JOB_NOT_FOUND, complete("missing", 1));
    }

    @Test
    void aFailedJobGoesBackToTheQueue() throws Exception {
        submit("job-1");
        claim("worker-1");

        FailJobResponse reply = this.<FailJobResponse>call(observer -> service.failJob(FailJobRequest.newBuilder()
                .setJobId("job-1").setFencingToken(1).setReason("boom").build(), observer));

        assertEquals(ReplyStatus.OK, reply.getStatus());
        assertEquals(JobState.QUEUED, machine.job("job-1").orElseThrow().state());
    }

    @Test
    void aHeartbeatKeepsTheLease() throws Exception {
        submit("job-1");
        claim("worker-1");
        leases.tick();
        nowNanos += TimeUnit.SECONDS.toNanos(11);

        HeartbeatResponse reply = this.<HeartbeatResponse>call(observer -> service.heartbeat(
                HeartbeatRequest.newBuilder().setWorkerId("worker-1")
                        .addRunningJobs(RunningJob.newBuilder().setJobId("job-1").setFencingToken(1))
                        .build(), observer));

        assertEquals(ReplyStatus.OK, reply.getStatus());
        assertEquals(0, leases.tick().size());
    }

    @Test
    void aFollowerDoesNotAcceptAResult() throws Exception {
        consensus.leader = false;

        assertEquals(ReplyStatus.NOT_LEADER, complete("job-1", 1));
    }
}
