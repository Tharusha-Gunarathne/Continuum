package io.continuum.worker;

import io.continuum.protocol.v1.*;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class WorkerLoopTest {

    /** A fake scheduler that records what the worker sends. */
    private static class Fake implements SchedulerApi {
        boolean isLeader = true;
        String type = "prime-count";
        String payload = "10";
        ReplyStatus reportStatus = ReplyStatus.OK;
        Runnable onComplete = () -> { };
        final List<CompleteJobRequest> completed = new ArrayList<>();
        final List<FailJobRequest> failed = new ArrayList<>();
        final List<HeartbeatRequest> heartbeats = new ArrayList<>();

        public ClaimJobResponse claim(ClaimJobRequest request) {
            if (!isLeader) {
                return ClaimJobResponse.newBuilder()
                        .setStatus(ReplyStatus.NOT_LEADER).setLeaderHint("node-3").build();
            }
            return ClaimJobResponse.newBuilder().setStatus(ReplyStatus.OK)
                    .setJobId("job-1").setType(type).setPayload(payload).setFencingToken(1).build();
        }

        public CompleteJobResponse complete(CompleteJobRequest request) {
            completed.add(request);
            onComplete.run();
            return CompleteJobResponse.newBuilder().setStatus(reportStatus).build();
        }

        public FailJobResponse fail(FailJobRequest request) {
            failed.add(request);
            return FailJobResponse.newBuilder().setStatus(reportStatus).build();
        }

        public HeartbeatResponse heartbeat(HeartbeatRequest request) {
            heartbeats.add(request);
            return HeartbeatResponse.newBuilder().setStatus(ReplyStatus.OK).build();
        }
    }

    private static WorkerLoop loop(Map<String, SchedulerApi> schedulers) {
        return new WorkerLoop("worker-1", new LeaderCaller(schedulers), 10);
    }

    @Test
    void followsTheHintAndCompletesTheJob() throws Exception {
        Fake follower = new Fake();
        follower.isLeader = false;
        Fake other = new Fake();
        Fake leader = new Fake();
        Map<String, SchedulerApi> schedulers = new LinkedHashMap<>();
        schedulers.put("node-1:9090", follower);
        schedulers.put("node-2:9090", other);
        schedulers.put("node-3:9090", leader);

        assertTrue(loop(schedulers).runOnce());

        assertEquals("4", leader.completed.get(0).getResult());
        assertEquals(1, leader.completed.get(0).getFencingToken());
        assertTrue(other.completed.isEmpty());
    }

    @Test
    void sendsFailJobWhenTheTaskThrows() throws Exception {
        Fake leader = new Fake();
        leader.type = "flaky";
        leader.payload = "1";

        loop(Map.of("node-1:9090", leader)).runOnce();

        assertEquals(1, leader.failed.size());
        assertTrue(leader.completed.isEmpty());
    }

    @Test
    void dropsAStaleResultWithoutRetrying() throws Exception {
        Fake leader = new Fake();
        leader.reportStatus = ReplyStatus.STALE_TOKEN;

        loop(Map.of("node-1:9090", leader)).runOnce();

        assertEquals(1, leader.completed.size());
    }

    @Test
    void heartbeatListsTheRunningJobWithItsToken() throws Exception {
        Fake leader = new Fake();
        WorkerLoop loop = loop(Map.of("node-1:9090", leader));
        leader.onComplete = loop::heartbeat;

        loop.runOnce();
        loop.heartbeat();

        assertEquals("job-1", leader.heartbeats.get(0).getRunningJobs(0).getJobId());
        assertEquals(1, leader.heartbeats.get(0).getRunningJobs(0).getFencingToken());
        assertEquals(0, leader.heartbeats.get(1).getRunningJobsCount());
    }
}
