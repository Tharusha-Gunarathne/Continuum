package io.continuum.core.replication;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

/** Stores currentTerm and votedFor in one row, so one write changes both. */
public final class SqlitePersistentStateStore implements PersistentStateStore, AutoCloseable {

    private final Connection connection;
    // Copies of the saved row. They change only after the write is durable.
    private long currentTerm;
    private Optional<String> votedFor = Optional.empty();

    public SqlitePersistentStateStore(Path file) {
        connection = Sqlite.open(file, """
                CREATE TABLE IF NOT EXISTS raft_state (
                    id        INTEGER PRIMARY KEY CHECK (id = 1),
                    term      INTEGER NOT NULL,
                    voted_for TEXT
                )""");
        try (PreparedStatement select = connection.prepareStatement("SELECT term, voted_for FROM raft_state");
             ResultSet row = select.executeQuery()) {
            if (row.next()) {
                currentTerm = row.getLong("term");
                votedFor = Optional.ofNullable(row.getString("voted_for"));
            }
        } catch (SQLException e) {
            close();
            throw new StorageException("cannot read the Raft state", e);
        }
    }

    @Override
    public synchronized long currentTerm() {
        return currentTerm;
    }

    @Override
    public synchronized Optional<String> votedFor() {
        return votedFor;
    }

    @Override
    public synchronized void save(long term, Optional<String> newVote) {
        if (term < currentTerm) {
            throw new IllegalStateException("term cannot go back from " + currentTerm + " to " + term);
        }
        // Two votes in one term can elect two leaders.
        if (term == currentTerm && votedFor.isPresent() && !votedFor.equals(newVote)) {
            throw new IllegalStateException("already voted for " + votedFor.get() + " in term " + term);
        }
        try (PreparedStatement upsert = connection.prepareStatement("""
                INSERT INTO raft_state (id, term, voted_for) VALUES (1, ?, ?)
                ON CONFLICT (id) DO UPDATE SET term = excluded.term, voted_for = excluded.voted_for""")) {
            upsert.setLong(1, term);
            upsert.setString(2, newVote.orElse(null));
            upsert.executeUpdate();
        } catch (SQLException e) {
            throw new StorageException("cannot save the Raft state", e);
        }
        currentTerm = term;
        votedFor = newVote;
    }

    @Override
    public synchronized void close() {
        try {
            connection.close();
        } catch (SQLException e) {
            throw new StorageException("cannot close the Raft state", e);
        }
    }
}
