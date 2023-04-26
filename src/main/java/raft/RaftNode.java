package raft;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.Consumer;

public class RaftNode {

    public enum NodeState { FOLLOWER, CANDIDATE, LEADER }

    public final int id;
    private final List<Integer> peerIds;
    private final BiFunction<Integer, Object, Object> send;
    private final Consumer<Object> applyCommand;
    private final Random rng;

    private int currentTerm;
    private Integer votedFor;
    private final List<LogEntry> log = new ArrayList<>();
    private int commitIndex = -1;
    private NodeState state = NodeState.FOLLOWER;
    private Integer leaderId;
    private Set<Integer> votesReceived = new HashSet<>();
    private final Map<Integer, Integer> nextIndex = new HashMap<>();
    private final Map<Integer, Integer> matchIndex = new HashMap<>();

    private final int electionTimeoutLo;
    private final int electionTimeoutHi;
    private int electionElapsed;
    private int electionTimeout;

    public RaftNode(
            int nodeId,
            List<Integer> peerIds,
            BiFunction<Integer, Object, Object> send,
            Consumer<Object> applyCommand,
            int electionTimeoutLo,
            int electionTimeoutHi,
            int heartbeatInterval,
            Random rng) {
        this.id = nodeId;
        this.peerIds = new ArrayList<>(peerIds);
        this.send = send;
        this.applyCommand = applyCommand != null ? applyCommand : command -> { };
        this.electionTimeoutLo = electionTimeoutLo;
        this.electionTimeoutHi = electionTimeoutHi;
        this.rng = rng != null ? rng : new Random(nodeId);
        this.electionTimeout = randomElectionTimeout();
    }

    private int randomElectionTimeout() {
        return electionTimeoutLo + rng.nextInt(electionTimeoutHi - electionTimeoutLo + 1);
    }

    private void resetElectionTimer() {
        electionElapsed = 0;
        electionTimeout = randomElectionTimeout();
    }

    private int lastLogIndex() {
        return log.size() - 1;
    }

    private int lastLogTerm() {
        return log.isEmpty() ? 0 : log.get(log.size() - 1).term();
    }

    private void stepDown(int term) {
        currentTerm = term;
        state = NodeState.FOLLOWER;
        votedFor = null;
        votesReceived = new HashSet<>();
    }

    public void tick() {
        if (state == NodeState.LEADER) {
            return;
        }
        electionElapsed++;
        if (electionElapsed >= electionTimeout) {
            startElection();
        }
    }

    private void startElection() {
        state = NodeState.CANDIDATE;
        currentTerm++;
        votedFor = id;
        votesReceived = new HashSet<>(Set.of(id));
        resetElectionTimer();

        RequestVote request = new RequestVote(currentTerm, id, lastLogIndex(), lastLogTerm());
        for (int peer : peerIds) {
            Object response = send.apply(peer, request);
            if (response != null) {
                handleRequestVoteResponse((RequestVoteResponse) response);
            }
        }
    }

    public RequestVoteResponse handleRequestVote(RequestVote request) {
        if (request.term() > currentTerm) {
            stepDown(request.term());
        }
        boolean logCurrent = request.lastLogTerm() > lastLogTerm()
                || (request.lastLogTerm() == lastLogTerm()
                && request.lastLogIndex() >= lastLogIndex());
        boolean grant = request.term() >= currentTerm
                && (votedFor == null || votedFor.equals(request.candidateId()))
                && logCurrent;
        if (grant) {
            votedFor = request.candidateId();
            resetElectionTimer();
        }
        return new RequestVoteResponse(currentTerm, grant, id);
    }

    private void handleRequestVoteResponse(RequestVoteResponse response) {
        if (response.term() > currentTerm) {
            stepDown(response.term());
            return;
        }
        if (state == NodeState.CANDIDATE && response.term() == currentTerm
                && response.voteGranted()) {
            votesReceived.add(response.voterId());
            int majority = (peerIds.size() + 1) / 2 + 1;
            if (votesReceived.size() >= majority) {
                state = NodeState.LEADER;
                leaderId = id;
            }
        }
    }

    public boolean isLeader() {
        return state == NodeState.LEADER;
    }

    public NodeState getState() {
        return state;
    }

    public int getCurrentTerm() {
        return currentTerm;
    }

    public Integer getLeaderId() {
        return leaderId;
    }

    public int getCommitIndex() {
        return commitIndex;
    }
}
