package io.continuum.core.consensus;

import lombok.Getter;
import lombok.experimental.Accessors;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Getter
@Accessors(fluent = true)
public class RaftNode {
    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;
    private long electionDeadline = 0;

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
}
