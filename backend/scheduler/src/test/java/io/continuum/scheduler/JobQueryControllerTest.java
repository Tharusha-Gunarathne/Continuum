package io.continuum.scheduler;

import com.google.protobuf.ByteString;
import io.continuum.core.consensus.ConsensusModule;
import io.continuum.core.replication.CommandRunner;
import io.continuum.core.replication.LogStore;
import io.continuum.protocol.v1.ClaimJob;
import io.continuum.protocol.v1.Command;
import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.SubmitJob;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = "continuum.replication.enabled=true")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class JobQueryControllerTest {

    @TempDir
    static Path directory;
    private static int nodeCount;

    @Autowired
    private WebApplicationContext context;
    @Autowired
    private CommandRunner commands;
    @Autowired
    private SingleNodeConsensus consensus;
    private MockMvc http;

    @DynamicPropertySource
    static void dataDirectory(DynamicPropertyRegistry registry) {
        registry.add("continuum.node.data-directory", () -> directory.resolve("node-" + ++nodeCount).toString());
    }

    @BeforeEach
    void submitTwoJobsAndClaimTheFirst() {
        http = MockMvcBuilders.webAppContextSetup(context).build();
        submit(1);
        submit(2);
        commands.run(Command.newBuilder()
                .setClaimJob(ClaimJob.newBuilder().setJobId("job-1").setWorkerId("worker-1").setLeaseMillis(5_000))
                .build()).join();
    }

    private void submit(int number) {
        commands.run(Command.newBuilder()
                .setSubmitJob(SubmitJob.newBuilder()
                        .setRequestId("request-" + number)
                        .setJobId("job-" + number)
                        .setType("hash"))
                .build()).join();
    }

    @Test
    void strongListContainsTheBarrier() throws Exception {
        http.perform(get("/api/v1/jobs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consistency").value("strong"))
                .andExpect(jsonPath("$.lastApplied").value(4))
                .andExpect(jsonPath("$.jobs.length()").value(2))
                .andExpect(jsonPath("$.jobs[0].jobId").value("job-2"))
                .andExpect(jsonPath("$.jobs[1].state").value("RUNNING"));
    }

    @Test
    void historyListsTheEventsOfOneJob() throws Exception {
        http.perform(get("/api/v1/jobs/job-1/history"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobId").value("job-1"))
                .andExpect(jsonPath("$.events.length()").value(2))
                .andExpect(jsonPath("$.events[1].logIndex").value(3))
                .andExpect(jsonPath("$.events[1].command").value("CLAIM_JOB"))
                .andExpect(jsonPath("$.events[1].workerId").value("worker-1"));
    }

    @Test
    void followerAnswersOnlyStaleReads() throws Exception {
        consensus.leader = false;

        http.perform(get("/api/v1/jobs"))
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.error").value("NOT_LEADER"))
                .andExpect(jsonPath("$.leaderId").value("node-2"));
        http.perform(get("/api/v1/jobs?consistency=stale"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.consistency").value("stale"))
                .andExpect(jsonPath("$.lastApplied").value(3))
                .andExpect(jsonPath("$.jobs.length()").value(2));
    }

    @Test
    void leaderWithoutAMajorityCannotAnswerAStrongRead() throws Exception {
        consensus.majority = false;

        http.perform(get("/api/v1/jobs"))
                .andExpect(status().isGatewayTimeout())
                .andExpect(jsonPath("$.error").value("TIMEOUT"));
    }

    @Test
    void wrongRequestsAreRejected() throws Exception {
        http.perform(get("/api/v1/jobs/job-9/history")).andExpect(status().isNotFound());
        http.perform(get("/api/v1/jobs?consistency=maybe")).andExpect(status().isBadRequest());
        http.perform(get("/api/v1/jobs?limit=0")).andExpect(status().isBadRequest());
        http.perform(get("/api/v1/jobs?limit=1001")).andExpect(status().isBadRequest());
        http.perform(get("/api/v1/jobs?limit=1")).andExpect(jsonPath("$.jobs.length()").value(1));
    }

    @TestConfiguration
    static class Consensus {
        @Bean
        SingleNodeConsensus consensus(LogStore log) {
            return new SingleNodeConsensus(log);
        }
    }

    static final class SingleNodeConsensus implements ConsensusModule {

        private final LogStore log;
        private volatile long commitIndex;
        private volatile boolean leader = true;
        private volatile boolean majority = true;

        SingleNodeConsensus(LogStore log) {
            this.log = log;
        }

        @Override
        public synchronized CompletableFuture<Long> propose(byte[] command) {
            long index = log.lastIndex() + 1;
            log.append(List.of(LogEntry.newBuilder()
                    .setIndex(index)
                    .setTerm(1)
                    .setCommand(ByteString.copyFrom(command))
                    .build()));
            if (majority) {
                commitIndex = index;
            }
            return CompletableFuture.completedFuture(index);
        }

        @Override
        public boolean isLeader() {
            return leader;
        }

        @Override
        public Optional<String> leaderId() {
            return Optional.of(leader ? "node-1" : "node-2");
        }

        @Override
        public long currentTerm() {
            return 1;
        }

        @Override
        public long commitIndex() {
            return commitIndex;
        }
    }
}
