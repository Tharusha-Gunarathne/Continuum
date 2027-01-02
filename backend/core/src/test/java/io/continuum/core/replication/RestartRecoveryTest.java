package io.continuum.core.replication;

import io.continuum.core.replication.ApplyResult.Status;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.CompleteJob;
import io.continuum.protocol.v1.ExpireClaim;
import io.continuum.protocol.v1.FailJob;
import io.continuum.protocol.v1.SubmitJob;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RestartRecoveryTest {

    private static final Command SUBMIT = Command.newBuilder()
            .setSubmitJob(SubmitJob.newBuilder()
                    .setRequestId("request-1")
                    .setJobId("job-1")
                    .setType("hash")
                    .setPayload("hello")
                    .setSubmittedAtMillis(1_000))
            .build();
    private static final Command CLAIM = Command.newBuilder()
            .setClaimJob(ClaimJob.newBuilder().setJobId("job-1").setWorkerId("worker-1").setLeaseMillis(5_000))
            .build();

    @TempDir
    Path directory;
    private JobStateMachine machine;

    @BeforeEach
    void open() {
        machine = new JobStateMachine(directory.resolve("jobs.db"));
    }

    @AfterEach
    void close() {
        machine.close();
    }

    private void restart() {
        close();
        open();
    }

    private void sql(String sql) throws SQLException {
        try (Connection connection = DriverManager.getConnection("jdbc:sqlite:" + directory.resolve("jobs.db"));
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    @Test
    void jobAndLastAppliedSurviveARestart() {
        machine.apply(1, SUBMIT);
        machine.apply(2, CLAIM);
        Job before = machine.job("job-1").orElseThrow();

        restart();

        assertEquals(2, machine.lastApplied());
        assertEquals(before, machine.job("job-1").orElseThrow());
    }

    @Test
    void failureAndExpiredLeaseCountsSurviveARestart() {
        machine.apply(1, SUBMIT);
        machine.apply(2, CLAIM);
        machine.apply(3, Command.newBuilder()
                .setExpireClaim(ExpireClaim.newBuilder().setJobId("job-1").setFencingToken(1))
                .build());
        machine.apply(4, CLAIM);
        machine.apply(5, Command.newBuilder()
                .setFailJob(FailJob.newBuilder().setJobId("job-1").setFencingToken(2).setReason("broken"))
                .build());

        restart();

        Job job = machine.job("job-1").orElseThrow();
        assertEquals(2, job.attempt());
        assertEquals(1, job.expiredLeases());
        assertEquals(1, job.failures());
    }

    @Test
    void entryIsNotAppliedTwoTimesAfterARestart() {
        machine.apply(1, SUBMIT);
        machine.apply(2, CLAIM);

        restart();

        assertThrows(IllegalArgumentException.class, () -> machine.apply(2, CLAIM));
        assertEquals(1, machine.job("job-1").orElseThrow().attempt());
    }

    @Test
    void deduplicationAndFencingWorkAfterARestart() {
        machine.apply(1, SUBMIT);
        machine.apply(2, CLAIM);

        restart();

        assertEquals(new ApplyResult(Status.OK, "job-1", 0), machine.apply(3, SUBMIT));
        assertEquals(Status.STALE_TOKEN, machine.apply(4, complete(0)).status());
        assertEquals(Status.OK, machine.apply(5, complete(1)).status());
    }

    private static Command complete(long token) {
        return Command.newBuilder()
                .setCompleteJob(CompleteJob.newBuilder().setJobId("job-1").setFencingToken(token).setResult("done"))
                .build();
    }

    @Test
    void failedSaveLeavesNoPartOfTheEntry() throws SQLException {
        sql("CREATE TRIGGER broken BEFORE UPDATE ON applied BEGIN SELECT RAISE(ABORT, 'disk error'); END");
        assertThrows(StorageException.class, () -> machine.apply(1, SUBMIT));
        assertEquals(0, machine.lastApplied());

        restart();

        assertEquals(0, machine.lastApplied());
        assertTrue(machine.job("job-1").isEmpty());

        sql("DROP TRIGGER broken");
        assertEquals(Status.OK, machine.apply(1, SUBMIT).status());
    }
}
