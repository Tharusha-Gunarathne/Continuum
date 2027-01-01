package io.continuum.core.replication;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

/** The durable job state. {@link JobStateMachine} is the only user, and its lock protects the connection. */
final class JobStore implements AutoCloseable {

    private final Connection connection;

    JobStore(Path file) {
        connection = Sqlite.open(file, """
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id              TEXT PRIMARY KEY,
                    request_id          TEXT    NOT NULL UNIQUE,
                    type                TEXT    NOT NULL,
                    payload             TEXT    NOT NULL,
                    submitted_at_millis INTEGER NOT NULL,
                    state               TEXT    NOT NULL,
                    attempt             INTEGER NOT NULL,
                    worker_id           TEXT    NOT NULL,
                    lease_millis        INTEGER NOT NULL,
                    result              TEXT    NOT NULL,
                    failure_reason      TEXT    NOT NULL
                )""", """
                CREATE TABLE IF NOT EXISTS applied (
                    id         INTEGER PRIMARY KEY CHECK (id = 1),
                    last_index INTEGER NOT NULL
                )""",
                "INSERT OR IGNORE INTO applied (id, last_index) VALUES (1, 0)");
    }

    long lastApplied() {
        try (PreparedStatement select = connection.prepareStatement("SELECT last_index FROM applied");
             ResultSet row = select.executeQuery()) {
            row.next();
            return row.getLong(1);
        } catch (SQLException e) {
            throw new StorageException("cannot read the last applied index", e);
        }
    }

    Optional<Job> byJobId(String jobId) {
        return findJob("SELECT * FROM jobs WHERE job_id = ?", jobId);
    }

    Optional<Job> byRequestId(String requestId) {
        return findJob("SELECT * FROM jobs WHERE request_id = ?", requestId);
    }

    private Optional<Job> findJob(String sql, String id) {
        try (PreparedStatement select = connection.prepareStatement(sql)) {
            select.setString(1, id);
            try (ResultSet row = select.executeQuery()) {
                return row.next() ? Optional.of(readJob(row)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new StorageException("cannot read job " + id, e);
        }
    }

    /**
     * Saves the job and the applied index in one transaction. After a crash, both are saved or both are missing,
     * so the node never applies an entry two times and never skips one.
     */
    void save(long index, Optional<Job> job) {
        try {
            connection.setAutoCommit(false);
            try {
                if (job.isPresent()) {
                    saveJob(job.get());
                }
                saveLastApplied(index);
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new StorageException("cannot save the result of log index " + index, e);
        }
    }

    private void saveJob(Job job) throws SQLException {
        try (PreparedStatement upsert = connection.prepareStatement("""
                INSERT INTO jobs (job_id, request_id, type, payload, submitted_at_millis,
                                  state, attempt, worker_id, lease_millis, result, failure_reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (job_id) DO UPDATE SET
                    state = excluded.state,
                    attempt = excluded.attempt,
                    worker_id = excluded.worker_id,
                    lease_millis = excluded.lease_millis,
                    result = excluded.result,
                    failure_reason = excluded.failure_reason""")) {
            upsert.setString(1, job.jobId());
            upsert.setString(2, job.requestId());
            upsert.setString(3, job.type());
            upsert.setString(4, job.payload());
            upsert.setLong(5, job.submittedAtMillis());
            upsert.setString(6, job.state().name());
            upsert.setLong(7, job.attempt());
            upsert.setString(8, job.workerId());
            upsert.setLong(9, job.leaseMillis());
            upsert.setString(10, job.result());
            upsert.setString(11, job.failureReason());
            upsert.executeUpdate();
        }
    }

    private void saveLastApplied(long index) throws SQLException {
        try (PreparedStatement update = connection.prepareStatement("UPDATE applied SET last_index = ?")) {
            update.setLong(1, index);
            update.executeUpdate();
        }
    }

    private static Job readJob(ResultSet row) throws SQLException {
        return new Job(
                row.getString("job_id"),
                row.getString("request_id"),
                row.getString("type"),
                row.getString("payload"),
                row.getLong("submitted_at_millis"),
                JobState.valueOf(row.getString("state")),
                row.getLong("attempt"),
                row.getString("worker_id"),
                row.getLong("lease_millis"),
                row.getString("result"),
                row.getString("failure_reason"));
    }

    @Override
    public void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            throw new StorageException("cannot close the job state", e);
        }
    }
}
