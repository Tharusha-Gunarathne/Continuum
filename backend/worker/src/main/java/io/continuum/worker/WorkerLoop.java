package io.continuum.worker;

import io.continuum.protocol.v1.ClaimJobRequest;
import io.continuum.protocol.v1.ClaimJobResponse;
import io.continuum.protocol.v1.CompleteJobRequest;
import io.continuum.protocol.v1.CompleteJobResponse;
import io.continuum.protocol.v1.FailJobRequest;
import io.continuum.protocol.v1.FailJobResponse;
import io.continuum.protocol.v1.HeartbeatRequest;
import io.continuum.protocol.v1.HeartbeatResponse;
import io.continuum.protocol.v1.ReplyStatus;
import io.continuum.protocol.v1.RunningJob;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/** Claims one job, runs it and reports the result. */
public class WorkerLoop {

    private final String workerId;
    private final LeaderCaller leader;
    private final long retryMillis;
    // Job ID to fencing token. The heartbeat thread reads it.
    private final Map<String, Long> running = new ConcurrentHashMap<>();

    public WorkerLoop(String workerId, LeaderCaller leader, long retryMillis) {
        this.workerId = workerId;
        this.leader = leader;
        this.retryMillis = retryMillis;
    }

    /** @return true if a job was run */
    public boolean runOnce() throws InterruptedException {
        ClaimJobRequest request = ClaimJobRequest.newBuilder().setWorkerId(workerId).build();
        Optional<ClaimJobResponse> reply = leader.call(api -> api.claim(request),
                ClaimJobResponse::getStatus, ClaimJobResponse::getLeaderHint);
        if (reply.isEmpty() || reply.get().getStatus() != ReplyStatus.OK) {
            return false;
        }

        ClaimJobResponse job = reply.get();
        running.put(job.getJobId(), job.getFencingToken());
        System.out.println("Claimed " + job.getJobId() + " with token " + job.getFencingToken());
        try {
            String result;
            try {
                result = Tasks.forType(job.getType()).run(job.getPayload(), job.getFencingToken());
            } catch (InterruptedException e) {
                throw e; // shutting down: the lease expires and another worker takes the job
            } catch (Exception e) {
                reportFailure(job, String.valueOf(e.getMessage()));
                return true;
            }
            reportResult(job, result);
            return true;
        } finally {
            running.remove(job.getJobId());
        }
    }

    private void reportResult(ClaimJobResponse job, String result) throws InterruptedException {
        CompleteJobRequest request = CompleteJobRequest.newBuilder()
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .setResult(result)
                .build();
        report(job.getJobId(), () -> leader.call(api -> api.complete(request),
                        CompleteJobResponse::getStatus, CompleteJobResponse::getLeaderHint)
                .map(CompleteJobResponse::getStatus));
    }

    private void reportFailure(ClaimJobResponse job, String reason) throws InterruptedException {
        FailJobRequest request = FailJobRequest.newBuilder()
                .setJobId(job.getJobId())
                .setFencingToken(job.getFencingToken())
                .setReason(reason)
                .build();
        report(job.getJobId(), () -> leader.call(api -> api.fail(request),
                        FailJobResponse::getStatus, FailJobResponse::getLeaderHint)
                .map(FailJobResponse::getStatus));
    }

    // Sends the same token again until a leader answers.
    private void report(String jobId, Supplier<Optional<ReplyStatus>> send) throws InterruptedException {
        while (true) {
            Optional<ReplyStatus> status = send.get();
            if (status.isPresent()) {
                System.out.println(status.get() == ReplyStatus.OK
                        ? "Reported " + jobId
                        : "Dropped the result of " + jobId + ": " + status.get());
                return;
            }
            Thread.sleep(retryMillis);
        }
    }

    public void heartbeat() {
        HeartbeatRequest.Builder request = HeartbeatRequest.newBuilder().setWorkerId(workerId);
        running.forEach((jobId, token) -> request.addRunningJobs(
                RunningJob.newBuilder().setJobId(jobId).setFencingToken(token)));
        HeartbeatRequest message = request.build();
        leader.call(api -> api.heartbeat(message),
                HeartbeatResponse::getStatus, HeartbeatResponse::getLeaderHint);
    }
}
