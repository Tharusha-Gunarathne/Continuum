package io.continuum.scheduler;

import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.ApplyLoop;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.JobStateMachine;
import io.continuum.core.replication.LogStore;
import io.continuum.core.replication.PersistentStateStore;
import io.continuum.core.replication.SqliteLogStore;
import io.continuum.core.replication.SqlitePersistentStateStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

/** Needs a {@link ConsensusModule} bean. */
@Configuration
@ConditionalOnProperty(name = "continuum.replication.enabled", havingValue = "true")
public class ReplicationConfiguration {

    private static final Duration COMMAND_TIMEOUT = Duration.ofSeconds(3);

    private final Path dataDirectory;

    public ReplicationConfiguration(@Value("${continuum.node.data-directory}") String dataDirectory) throws IOException {
        this.dataDirectory = Files.createDirectories(Path.of(dataDirectory));
    }

    @Bean
    public LogStore logStore() {
        return new SqliteLogStore(dataDirectory.resolve("log.db"));
    }

    @Bean
    public PersistentStateStore persistentStateStore() {
        return new SqlitePersistentStateStore(dataDirectory.resolve("raft-state.db"));
    }

    @Bean
    public JobStateMachine jobStateMachine() {
        return new JobStateMachine(dataDirectory.resolve("jobs.db"));
    }

    @Bean(initMethod = "start")
    public ApplyLoop applyLoop(ConsensusModule consensus, LogStore log, JobStateMachine stateMachine) {
        return new ApplyLoop(consensus, log, stateMachine);
    }

    @Bean
    public CommandRunner commandRunner(ConsensusModule consensus, ApplyLoop applyLoop) {
        return new CommandRunner(consensus, applyLoop, COMMAND_TIMEOUT);
    }
}
