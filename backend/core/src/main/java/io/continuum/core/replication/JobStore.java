package io.continuum.core.replication;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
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
                    failures            INTEGER NOT NULL,
                    expired_leases      INTEGER NOT NULL,
                    worker_id           TEXT    NOT NULL,
                    lease_millis        INTEGER NOT NULL,
                    result              TEXT    NOT NULL,
                    failure_reason      TEXT    NOT NULL
                )""", """
                CREATE TABLE IF NOT EXISTS applied (
                    id         INTEGER PRIMARY KEY CHECK (id = 1),
                    last_index INTEGER NOT NULL
                )""", """
                CREATE TABLE IF NOT EXISTS job_history (
                    log_index INTEGER PRIMARY KEY,
                    job_id    TEXT    NOT NULL,
                    command   TEXT    NOT NULL,
                    status    TEXT    NOT NULL,
                    state     TEXT    NOT NULL,
                    attempt   INTEGER NOT NULL,
                    worker_id TEXT    NOT NULL
                )""",
                "CREATE INDEX IF NOT EXISTS job_history_by_job ON job_history (job_id, log_index)",
                "CREATE INDEX IF NOT EXISTS jobs_by_state ON jobs (state)",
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

    Optional<Job> oldestQueued() {
        return findJob("SELECT * FROM jobs WHERE state = ? ORDER BY rowid LIMIT 1", JobState.QUEUED.name());
    }

    private Optional<Job> findJob(String sql, String value) {
        try (PreparedStatement select = connection.prepareStatement(sql)) {
            select.setString(1, value);
            try (ResultSet row = select.executeQuery()) {
                return row.next() ? Optional.of(readJob(row)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new StorageException("cannot read job with " + value, e);
        }
    }

    /** The newest jobs first. */
    List<Job> newestJobs(int limit) {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT * FROM jobs ORDER BY rowid DESC LIMIT ?")) {
            select.setInt(1, limit);
            try (ResultSet row = select.executeQuery()) {
                List<Job> jobs = new ArrayList<>();
                while (row.next()) {
                    jobs.add(readJob(row));
                }
                return jobs;
            }
        } catch (SQLException e) {
            throw new StorageException("cannot read the job list", e);
        }
    }

    /** The oldest command first. */
    List<JobHistoryEntry> history(String jobId) {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT * FROM job_history WHERE job_id = ? ORDER BY log_index")) {
            select.setString(1, jobId);
            try (ResultSet row = select.executeQuery()) {
                List<JobHistoryEntry> history = new ArrayList<>();
                while (row.next()) {
                    history.add(new JobHistoryEntry(
                            row.getLong("log_index"),
                            row.getString("command"),
                            ApplyResult.Status.valueOf(row.getString("status")),
                            JobState.valueOf(row.getString("state")),
                            row.getLong("attempt"),
                            row.getString("worker_id")));
                }
                return history;
            }
        } catch (SQLException e) {
            throw new StorageException("cannot read the history of job " + jobId, e);
        }
    }

    /**
     * Saves the job, its history entry and the applied index in one transaction. After a crash, all
     * are saved or all are missing, so the node never applies an entry two times and never skips one.
     */
    void save(long index, String command, ApplyResult.Status status, Optional<Job> job) {
        try {
            connection.setAutoCommit(false);
            try {
                if (job.isPresent()) {
                    saveJob(job.get());
                    saveHistory(index, command, status, job.get());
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
                                  state, attempt, failures, expired_leases,
                                  worker_id, lease_millis, result, failure_reason)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (job_id) DO UPDATE SET
                    state = excluded.state,
                    attempt = excluded.attempt,
                    failures = excluded.failures,
                    expired_leases = excluded.expired_leases,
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
            upsert.setInt(8, job.failures());
            upsert.setInt(9, job.expiredLeases());
            upsert.setString(10, job.workerId());
            upsert.setLong(11, job.leaseMillis());
            upsert.setString(12, job.result());
            upsert.setString(13, job.failureReason());
            upsert.executeUpdate();
        }
    }

    private void saveHistory(long index, String command, ApplyResult.Status status, Job job) throws SQLException {
        try (PreparedStatement insert = connection.prepareStatement("""
                INSERT INTO job_history (log_index, job_id, command, status, state, attempt, worker_id)
                VALUES (?, ?, ?, ?, ?, ?, ?)""")) {
            insert.setLong(1, index);
            insert.setString(2, job.jobId());
            insert.setString(3, command);
            insert.setString(4, status.name());
            insert.setString(5, job.state().name());
            insert.setLong(6, job.attempt());
            insert.setString(7, job.workerId());
            insert.executeUpdate();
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
                row.getInt("failures"),
                row.getInt("expired_leases"),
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
