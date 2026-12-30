package io.continuum.core.consensus;

import lombok.Getter;
import lombok.experimental.Accessors;

@Getter
@Accessors(fluent = true)
public class RaftNode {
    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;

    public void observeTerm(long term){
        if (term>currentTerm){
            currentTerm=term;
            role=Role.FOLLOWER;
            votedFor=null;
        }
    }
}
