package io.continuum.core.replication;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.SubmitJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ApplyLoopTest {

    private final FakeConsensus consensus = new FakeConsensus();
    private final LogStore log = new InMemoryLogStore();
    @TempDir
    Path directory;
    private JobStateMachine machine;
    private ApplyLoop loop;

    @BeforeEach
    void open() {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
        loop = new ApplyLoop(consensus, log, machine);
    }

    @AfterEach
    void close() {
        loop.close();
        machine.close();
    }

    private static Command submit(int number) {
        return Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId("request-" + number)
                        .setJobId("job-" + number)
                        .setType("hash"))
                .build();
    }

    private void append(Command command) {
        log.append(List.of(LogEntry.newBuilder()
                .setIndex(log.lastIndex() + 1)
                .setTerm(1)
                .setCommand(command.toByteString())
                .build()));
    }

    private static ApplyResult get(CompletableFuture<ApplyResult> future) throws Exception {
        return future.get(5, TimeUnit.SECONDS);
    }

    @Test
    void appliesOnlyCommittedEntries() {
        append(submit(1));
        append(submit(2));
        append(submit(3));

        consensus.commitIndex = 2;
        loop.applyCommitted();
        assertEquals(2, machine.lastApplied());
        assertTrue(machine.job("job-3").isEmpty());

        consensus.commitIndex = 3;
        loop.applyCommitted();
        assertTrue(machine.job("job-3").isPresent());
    }

    @Test
    void backgroundLoopCompletesTheWaitingCaller() throws Exception {
        append(submit(1));
        CompletableFuture<ApplyResult> result = loop.resultOf(1, submit(1));
        loop.start();
        assertFalse(result.isDone());

        consensus.commitIndex = 1;
        assertEquals(new ApplyResult(Status.OK, "job-1", 0), get(result));
    }

    @Test
    void resultIsAvailableAfterTheEntryWasApplied() throws Exception {
        append(submit(1));
        consensus.commitIndex = 1;
        loop.applyCommitted();

        assertEquals(Status.OK, get(loop.resultOf(1, submit(1))).status());
    }

    @Test
    void callerFailsWhenANewLeaderReplacedItsEntry() {
        CompletableFuture<ApplyResult> result = loop.resultOf(1, submit(1));
        append(submit(2));
        consensus.commitIndex = 1;
        loop.applyCommitted();

        assertThrows(ExecutionException.class, () -> get(result));
        assertThrows(ExecutionException.class, () -> get(loop.resultOf(1, submit(1))));
    }

    @Test
    void missingCommittedEntryStopsTheLoop() {
        CompletableFuture<ApplyResult> result = loop.resultOf(1, submit(1));
        consensus.commitIndex = 1;
        loop.start();

        assertThrows(ExecutionException.class, () -> get(result));
        assertThrows(ExecutionException.class, () -> get(loop.resultOf(2, submit(2))));
        assertEquals(0, machine.lastApplied());
    }

    @Test
    void closeFailsWaitingCallers() {
        CompletableFuture<ApplyResult> result = loop.resultOf(1, submit(1));
        loop.close();
        assertThrows(ExecutionException.class, () -> get(result));
    }

    private static final class FakeConsensus implements ConsensusModule {

        private volatile long commitIndex;

        @Override
        public CompletableFuture<Long> propose(byte[] command) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean isLeader() {
            return true;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of("node-1");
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
