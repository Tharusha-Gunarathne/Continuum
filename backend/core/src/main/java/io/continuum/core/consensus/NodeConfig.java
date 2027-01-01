package io.continuum.core.consensus;

import java.util.List;

public record NodeConfig(String id, int grpcPort, String dataDirectory, List<Peer> peers) {}

