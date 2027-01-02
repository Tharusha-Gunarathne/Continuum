package io.continuum.scheduler;

import com.google.protobuf.ByteString;
import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyLoop;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.InMemoryLogStore;
import io.continuum.core.replication.JobState;
import io.continuum.core.replication.JobStateMachine;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.SubmitJob;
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

import static org.junit.jupiter.api.Assertions.*;

class LeaseManagerTest {

    /** A fake, not Raft: every proposed command is committed at once. */
    private static class FakeConsensus implements ConsensusModule {
        final InMemoryLogStore log = new InMemoryLogStore();
        volatile boolean leader = true;
        volatile long term = 1;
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
            return term;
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
    private LeaseManager leases;
    private long nowNanos;

    @BeforeEach
    void open() throws Exception {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
        loop = new ApplyLoop(consensus, consensus.log, machine);
        loop.start();
        commands = new CommandRunner(consensus, loop, Duration.ofSeconds(5));
        leases = new LeaseManager(consensus, commands,
                () -> machine.newestJobs(Integer.MAX_VALUE).stream()
                        .filter(job -> job.state() == JobState.RUNNING)
                        .toList(),
                10_000, () -> nowNanos, () -> 123L);

        commands.run(Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId("r1").setJobId("job-1").setType("hash").setPayload("0:a"))
                .build()).get(5, TimeUnit.SECONDS);
        commands.run(Command.newBuilder()
                .setClaimJob(ClaimJob.newBuilder()
                        .setJobId("job-1").setWorkerId("worker-1").setLeaseMillis(10_000))
                .build()).get(5, TimeUnit.SECONDS);
        leases.tick();
    }

    @AfterEach
    void close() {
        leases.close();
        loop.close();
        machine.close();
    }

    private void passSeconds(long seconds) {
        nowNanos += TimeUnit.SECONDS.toNanos(seconds);
    }

    private JobState state() {
        return machine.job("job-1").orElseThrow().state();
    }

    @Test
    void expiresAJobWithoutHeartbeats() throws Exception {
        passSeconds(11);

        var proposed = leases.tick();

        assertEquals(1, proposed.size());
        proposed.get(0).get(5, TimeUnit.SECONDS);
        assertEquals(JobState.QUEUED, state());
    }

    @Test
    void regularHeartbeatsKeepTheLease() {
        for (int second = 0; second < 30; second++) {
            passSeconds(1);
            leases.heartbeat("worker-1", "job-1", 1);
            assertTrue(leases.tick().isEmpty());
        }
        assertEquals(JobState.RUNNING, state());
    }

    @Test
    void aWrongTokenOrWorkerDoesNotRenew() {
        passSeconds(11);
        leases.heartbeat("worker-1", "job-1", 2);
        leases.heartbeat("worker-2", "job-1", 1);

        assertEquals(1, leases.tick().size());
    }

    @Test
    void aNewLeaderGivesOneFullLease() {
        passSeconds(11);
        consensus.term = 2;

        assertTrue(leases.tick().isEmpty());
        passSeconds(11);
        assertEquals(1, leases.tick().size());
    }

    @Test
    void aFollowerExpiresNothing() {
        consensus.leader = false;
        passSeconds(60);

        assertTrue(leases.tick().isEmpty());
    }
}
