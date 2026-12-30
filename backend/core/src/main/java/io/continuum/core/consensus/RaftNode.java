package io.continuum.core.consensus;

import io.continuum.protocol.v1.LogEntry;
import io.continuum.protocol.v1.RequestVoteRequest;
import io.continuum.protocol.v1.RequestVoteResponse;
import lombok.Getter;
import lombok.experimental.Accessors;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Getter
@Accessors(fluent = true)
public class RaftNode {
    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;
    private long electionDeadline = 0;
    private final List<LogEntry> log = new ArrayList<>();

    public void observeTerm(long term){
        if (term>currentTerm){
            currentTerm=term;
            role=Role.FOLLOWER;
            votedFor=null;
        }
    }

    public void resetElectionTimer(long nowNanos) {
        long timeoutMillis = ThreadLocalRandom.current().nextLong(150, 301);
        electionDeadline = nowNanos + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    }

    public boolean electionTimedOut(long nowNanos) {
        return role != Role.LEADER && nowNanos - electionDeadline >= 0;
    }

    public RequestVoteResponse handleRequestVote(RequestVoteRequest request, long nowNanos) {
        observeTerm(request.getTerm());

        boolean sameTerm = request.getTerm() == currentTerm;
        boolean voteIsFree = votedFor == null || votedFor.equals(request.getCandidateId());
        boolean granted = sameTerm && voteIsFree && logIsUpToDate(request);

        if (granted) {
            votedFor = request.getCandidateId();
            resetElectionTimer(nowNanos);
        }

        return RequestVoteResponse.newBuilder()
                .setTerm(currentTerm)
                .setVoteGranted(granted)
                .build();
    }

    public long lastLogIndex() {
        return log.size();
    }

    public long lastLogTerm() {
        if (log.isEmpty()) {
            return 0;
        }
        return log.getLast().getTerm();
    }

    private boolean logIsUpToDate(RequestVoteRequest request) {
        if (request.getLastLogTerm() != lastLogTerm()) {
            return request.getLastLogTerm() > lastLogTerm();
        }
        return request.getLastLogIndex() >= lastLogIndex();
    }
}
