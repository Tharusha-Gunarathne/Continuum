package io.continuum.core.replication;

import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;

final class Sqlite {

    private Sqlite() {}

    /** Opens the file, or creates it, and runs the setup statements. */
    static Connection open(Path file, String... setup) {
        try {
            Connection connection = DriverManager.getConnection("jdbc:sqlite:" + file);
            try (Statement statement = connection.createStatement()) {
                statement.execute("PRAGMA journal_mode=WAL");
                // With WAL, only FULL syncs the disk at each commit. NORMAL can lose the last commits.
                statement.execute("PRAGMA synchronous=FULL");
                for (String sql : setup) {
                    statement.execute(sql);
                }
            } catch (SQLException e) {
                connection.close();
                throw e;
            }
            return connection;
        } catch (SQLException e) {
            throw new StorageException("cannot open " + file, e);
        }
    }
}
