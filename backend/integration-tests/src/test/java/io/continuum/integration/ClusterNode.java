package io.continuum.integration;

import io.continuum.core.consensus.ConsensusModule;

/** One node that LocalCluster can start and stop. The real Raft node plugs in here. */
public interface ClusterNode extends AutoCloseable {

    void start() throws Exception;

    ConsensusModule consensus();

    @Override
    void close();
}
