package io.continuum.scheduler;

import io.continuum.core.consensus.RaftNode;
import io.grpc.Grpc;
import io.grpc.InsecureServerCredentials;
import io.grpc.Server;

import java.io.IOException;

public class RaftServer {
    private final Server server;

    public RaftServer(int port, RaftNode node) {
        this.server = Grpc.newServerBuilderForPort(
                        port, InsecureServerCredentials.create())
                .addService(new RaftGrpcService(node))
                .build();
    }

    public void start() throws IOException {
        server.start();
    }

    public void stop() {
        server.shutdownNow();
    }
}
