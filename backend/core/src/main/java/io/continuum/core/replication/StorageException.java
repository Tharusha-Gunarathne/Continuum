package io.continuum.core.replication;

/** The disk or the database failed. The node must not reply as if the data is saved. */
public class StorageException extends RuntimeException {

    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
}
