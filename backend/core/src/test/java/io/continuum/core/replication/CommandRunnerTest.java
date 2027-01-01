package io.continuum.core.replication;

import com.google.protobuf.ByteString;
import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.ReadBarrier;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandRunnerTest {

    private static final Command SUBMIT = Command.newBuilder()
            .setSubmitJob(SubmitJob.newBuilder().setRequestId("request-1").setJobId("job-1").setType("hash"))
            .build();

    @TempDir
    Path directory;
    private final LogStore log = new InMemoryLogStore();
    private final FakeConsensus consensus = new FakeConsensus();
    private JobStateMachine machine;
    private ApplyLoop loop;
    private CommandRunner runner;

    @BeforeEach
    void open() {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
        loop = new ApplyLoop(consensus, log, machine);
        runner = new CommandRunner(consensus, loop, Duration.ofSeconds(5));
    }

    @AfterEach
    void close() {
        loop.close();
        machine.close();
    }

    private static <T> T get(CompletableFuture<T> future) throws Exception {
        return future.get(5, TimeUnit.SECONDS);
    }

    @Test
    void commandReturnsItsResultAfterTheCommit() throws Exception {
        CompletableFuture<ApplyResult> result = runner.run(SUBMIT);
        loop.applyCommitted();
        assertFalse(result.isDone());

        consensus.commitIndex = 1;
        loop.applyCommitted();
        assertEquals(new ApplyResult(Status.OK, "job-1", 0), get(result));
    }

    @Test
    void readBarrierWaitsForTheEarlierCommands() throws Exception {
        runner.run(SUBMIT);
        CompletableFuture<ApplyResult> barrier = runner.readBarrier();

        consensus.commitIndex = 1;
        loop.applyCommitted();
        assertFalse(barrier.isDone());

        consensus.commitIndex = 2;
        loop.applyCommitted();
        assertEquals(Status.OK, get(barrier).status());
        assertTrue(machine.job("job-1").isPresent());
    }

    @Test
    void followerRejectsTheCommandAndNamesTheLeader() {
        consensus.leader = false;

        ExecutionException error = assertThrows(ExecutionException.class, () -> get(runner.readBarrier()));
        assertEquals(Optional.of("node-2"), assertInstanceOf(NotLeaderException.class, error.getCause()).leaderId());
        assertEquals(0, log.lastIndex());
    }

    @Test
    void leaderWithoutAMajorityTimesOut() {
        CommandRunner shortRunner = new CommandRunner(consensus, loop, Duration.ofMillis(20));

        ExecutionException error = assertThrows(ExecutionException.class, () -> get(shortRunner.readBarrier()));
        assertInstanceOf(TimeoutException.class, error.getCause());
    }

    @Test
    void barrierFailsWhenANewLeaderPutsItsOwnBarrierThere() {
        CompletableFuture<ApplyResult> barrier = runner.readBarrier();
        log.truncateFrom(1);
        consensus.propose(Command.newBuilder()
                .setReadBarrier(ReadBarrier.newBuilder().setRequestId("other"))
                .build().toByteArray());

        consensus.commitIndex = 1;
        loop.applyCommitted();
        assertThrows(ExecutionException.class, () -> get(barrier));
    }

    private final class FakeConsensus implements ConsensusModule {

        private volatile long commitIndex;
        private boolean leader = true;

        @Override
        public CompletableFuture<Long> propose(byte[] command) {
            long index = log.lastIndex() + 1;
            log.append(List.of(LogEntry.newBuilder()
                    .setIndex(index)
                    .setTerm(1)
                    .setCommand(ByteString.copyFrom(command))
                    .build()));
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
}
