package io.continuum.integration;

import io.continuum.core.consensus.NodeConfig;
import io.continuum.core.fault.FaultFilter;

/** Tells LocalCluster how to build a node. */
@FunctionalInterface
public interface NodeFactory {

    ClusterNode create(NodeConfig config, FaultFilter faultFilter) throws Exception;
}
