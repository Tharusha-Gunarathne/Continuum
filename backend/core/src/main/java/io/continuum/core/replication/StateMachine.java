package io.continuum.core.replication;

import io.continuum.protocol.v1.Command;

/** Applies committed commands in log order. The same commands must give the same state on every node. */
public interface StateMachine {

    ApplyResult apply(long index, Command command);

    /** The index of the last applied entry, or 0. */
    long lastApplied();
}
