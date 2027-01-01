package io.continuum.core.replication;

import com.google.protobuf.ByteString;
import io.continuum.protocol.v1.LogEntry;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;

/** The durable Raft log. Each node has its own file. Use a different file from the other stores. */
public final class SqliteLogStore implements LogStore, AutoCloseable {

    private final Connection connection;

    public SqliteLogStore(Path file) {
        connection = Sqlite.open(file, """
                CREATE TABLE IF NOT EXISTS log (
                    idx     INTEGER PRIMARY KEY,
                    term    INTEGER NOT NULL,
                    command BLOB    NOT NULL
                )""");
    }

    @Override
    public synchronized void append(List<LogEntry> entries) {
        LogEntries.requireContiguous(lastIndex(), entries);
        if (entries.isEmpty()) {
            return;
        }
        try {
            // One transaction: a crash leaves all of the entries or none of them.
            connection.setAutoCommit(false);
            try (PreparedStatement insert = connection.prepareStatement(
                    "INSERT INTO log (idx, term, command) VALUES (?, ?, ?)")) {
                for (LogEntry entry : entries) {
                    insert.setLong(1, entry.getIndex());
                    insert.setLong(2, entry.getTerm());
                    insert.setBytes(3, entry.getCommand().toByteArray());
                    insert.addBatch();
                }
                insert.executeBatch();
                connection.commit();
            } catch (SQLException e) {
                connection.rollback();
                throw e;
            } finally {
                connection.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new StorageException("cannot append to the log", e);
        }
    }

    @Override
    public synchronized void truncateFrom(long index) {
        LogEntries.requireValidTruncateIndex(index);
        try (PreparedStatement delete = connection.prepareStatement("DELETE FROM log WHERE idx >= ?")) {
            delete.setLong(1, index);
            delete.executeUpdate();
        } catch (SQLException e) {
            throw new StorageException("cannot truncate the log from index " + index, e);
        }
    }

    @Override
    public synchronized Optional<LogEntry> entryAt(long index) {
        try (PreparedStatement select = connection.prepareStatement(
                "SELECT term, command FROM log WHERE idx = ?")) {
            select.setLong(1, index);
            try (ResultSet row = select.executeQuery()) {
                if (!row.next()) {
                    return Optional.empty();
                }
                return Optional.of(LogEntry.newBuilder()
                        .setIndex(index)
                        .setTerm(row.getLong("term"))
                        .setCommand(ByteString.copyFrom(row.getBytes("command")))
                        .build());
            }
        } catch (SQLException e) {
            throw new StorageException("cannot read log index " + index, e);
        }
    }

    @Override
    public synchronized long lastIndex() {
        try (PreparedStatement select = connection.prepareStatement("SELECT COALESCE(MAX(idx), 0) FROM log");
             ResultSet row = select.executeQuery()) {
            row.next();
            return row.getLong(1);
        } catch (SQLException e) {
            throw new StorageException("cannot read the last log index", e);
        }
    }

    @Override
    public synchronized long lastTerm() {
        return termAt(lastIndex());
    }

    @Override
    public synchronized long termAt(long index) {
        if (index == 0) {
            return 0;
        }
        return entryAt(index)
                .orElseThrow(() -> new NoSuchElementException("no log entry at index " + index))
                .getTerm();
    }

    @Override
    public synchronized void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            throw new StorageException("cannot close the log", e);
        }
    }
}
