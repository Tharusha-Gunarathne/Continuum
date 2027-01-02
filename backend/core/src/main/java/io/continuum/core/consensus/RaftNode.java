package io.continuum.core.consensus;

import io.continuum.protocol.v1.*;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.experimental.Accessors;

import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

@Getter
@Accessors(fluent = true)
@RequiredArgsConstructor
public class RaftNode {
    private final String id;
    private Role role = Role.FOLLOWER;
    private long currentTerm = 0;
    private String votedFor = null;
    private String leaderId = null;
    private long electionDeadline = 0;
    private final List<LogEntry> log = new ArrayList<>();
    private final Set<String> votesReceived = new HashSet<>();

    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private long commitIndex = 0;

    public synchronized void observeTerm(long term){
        if (term>currentTerm){
            currentTerm=term;
            role=Role.FOLLOWER;
            votedFor=null;
            leaderId=null;
        }
    }

    public synchronized void resetElectionTimer(long nowNanos) {
        long timeoutMillis = ThreadLocalRandom.current().nextLong(150, 301);
        electionDeadline = nowNanos + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
    }

    public synchronized boolean electionTimedOut(long nowNanos) {
        return role != Role.LEADER && nowNanos - electionDeadline >= 0;
    }

    public synchronized RequestVoteResponse handleRequestVote(RequestVoteRequest request, long nowNanos) {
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

    public synchronized long lastLogIndex() {
        return log.size();
    }

    public synchronized long lastLogTerm() {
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

    public synchronized RequestVoteRequest startElection(long nowNanos) {
        role = Role.CANDIDATE;
        currentTerm += 1;
        votedFor = id;
        votesReceived.clear();
        votesReceived.add(id);
        resetElectionTimer(nowNanos);
        leaderId=null;

        return RequestVoteRequest.newBuilder()
                .setTerm(currentTerm)
                .setCandidateId(id)
                .setLastLogIndex(lastLogIndex())
                .setLastLogTerm(lastLogTerm())
                .build();
    }

    public synchronized void handleVoteResponse(String voterId, RequestVoteResponse response, int clusterSize) {
        observeTerm(response.getTerm());

        if (role != Role.CANDIDATE || response.getTerm() != currentTerm || !response.getVoteGranted()) {
            return;
        }

        votesReceived.add(voterId);

        if (votesReceived.size() >= clusterSize / 2 + 1) {
            role = Role.LEADER;
            leaderId = id;
            nextIndex.clear();
            matchIndex.clear();

            Command noop = Command.newBuilder().setNoop(Noop.getDefaultInstance()).build();
            LogEntry entry = LogEntry.newBuilder()
                    .setIndex(lastLogIndex()+1)
                    .setTerm(currentTerm)
                    .setCommand(noop.toByteString())
                    .build();
            log.add(entry);
        }
    }

    public synchronized AppendEntriesResponse handleAppendEntries(AppendEntriesRequest request, long nowNanos) {
        observeTerm(request.getTerm());

        boolean fromCurrentLeader = request.getTerm() == currentTerm;

        AppendEntriesResponse.Builder responseBuilder = AppendEntriesResponse.newBuilder()
                .setTerm(currentTerm);

        if (!fromCurrentLeader)
            return responseBuilder.setSuccess(false).build();

        role = Role.FOLLOWER;
        leaderId = request.getLeaderId();
        resetElectionTimer(nowNanos);

        List<LogEntry> entriesList = request.getEntriesList();
        long index = request.getPrevLogIndex();
        long term = request.getPrevLogTerm();

        if(lastLogIndex()>=index && term==termAt(index)){
            long entryNumber = index+1;
            for (LogEntry entry : entriesList) {
                if (entryNumber > log.size()) {
                    // missing: add it
                    log.add(entry);
                } else if (termAt(entryNumber)==entry.getTerm()) {
                    // same: nothing to do
                } else {
                    // different: remove mine and everything after it, then add
                    log.subList((int) (entryNumber - 1), log.size()).clear();
                    log.add(entry);
                }
                entryNumber++;
            }
            long confirmed = request.getPrevLogIndex()+request.getEntriesCount();
            if(commitIndex < Math.min(confirmed, request.getLeaderCommit()))
                commitIndex = Math.min(confirmed, request.getLeaderCommit());

            return responseBuilder
                    .setSuccess(true)
                    .build();
        }
        return responseBuilder.setSuccess(false).build();
    }

    public synchronized Optional<AppendEntriesRequest> createAppendEntries(String peerId){
        if (role != Role.LEADER) return Optional.empty();
        long index = nextIndexFor(peerId);
        long prevIndex = index-1;

        return Optional.of(AppendEntriesRequest.newBuilder()
                .setTerm(currentTerm)
                .setLeaderId(id)
                .setPrevLogIndex(prevIndex)
                .setPrevLogTerm(termAt(prevIndex))
                .setLeaderCommit(commitIndex)
                .addAllEntries(log().subList((int) index-1,log.size()))
                .build());
    }

    private long nextIndexFor(String peerId) {
        return nextIndex.computeIfAbsent(peerId, key -> lastLogIndex()+1);
    }

    private long termAt(long index){
        if(index==0) return 0;
        return log.get((int) index - 1).getTerm();
    }

    public synchronized void handleAppendEntriesResponse(String peerId, AppendEntriesRequest request, AppendEntriesResponse response, int clusterSize){
        observeTerm(response.getTerm());

        if (role != Role.LEADER || response.getTerm() < currentTerm) return;
        
        if(response.getSuccess()){
            long index = request.getPrevLogIndex() + request.getEntriesCount();
            if(matchIndex().getOrDefault(peerId, 0L)<index) {
                matchIndex.put(peerId, index); // problem : match index gets overwritten from previous requests
                advanceCommitIndex(clusterSize);
            }
            nextIndex.put(peerId, index+1);
        }else{
            if(currentTerm != request.getTerm()) return; // the answer is to a message from an old term
            nextIndex.put(peerId, request.getPrevLogIndex());
        }
    }

    private void advanceCommitIndex(int clusterSize){
        long index=log.size();
        long entriesMatched=0;
        while(index>commitIndex){
            for (Map.Entry<String, Long> entry : matchIndex.entrySet()) {
                if(index==entry.getValue()) entriesMatched++;
            }
            if(currentTerm==termAt(index) && clusterSize/2<=entriesMatched) break;
            --index;
        }
        commitIndex=index;
    }
}
