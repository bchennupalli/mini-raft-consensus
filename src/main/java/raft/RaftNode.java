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

/**
 * Core Raft consensus logic for a single node.
 *
 * <p>Implements the subset of the Raft paper needed for a working replicated
 * log: leader election (RequestVote) and log replication (AppendEntries),
 * including the log-consistency check and commit-index advancement rules.
 * Timing is driven externally via {@link #tick()} calls from a {@link Cluster}
 * rather than real threads/timers, which keeps the whole simulation
 * deterministic and fast to test.
 */
public class RaftNode {

    public enum NodeState { FOLLOWER, CANDIDATE, LEADER }

    public final int id;
    private final List<Integer> peerIds;
    private final BiFunction<Integer, Object, Object> send; // (toId, message) -> response or null
    private final Consumer<Object> applyCommand;
    private final Random rng;

    private int currentTerm = 0;
    private Integer votedFor = null;
    private final List<LogEntry> log = new ArrayList<>();

    private int commitIndex = -1;
    private int lastApplied = -1;

    private NodeState state = NodeState.FOLLOWER;
    private Integer leaderId = null;
    private Set<Integer> votesReceived = new HashSet<>();

    // Leader-only state.
    private final Map<Integer, Integer> nextIndex = new HashMap<>();
    private final Map<Integer, Integer> matchIndex = new HashMap<>();

    private final int electionTimeoutLo;
    private final int electionTimeoutHi;
    private final int heartbeatInterval;
    private int electionElapsed = 0;
    private int electionTimeout;
    private int heartbeatElapsed = 0;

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
        this.applyCommand = applyCommand != null ? applyCommand : (cmd -> { });
        this.rng = rng != null ? rng : new Random(nodeId);
        this.electionTimeoutLo = electionTimeoutLo;
        this.electionTimeoutHi = electionTimeoutHi;
        this.heartbeatInterval = heartbeatInterval;
        this.electionTimeout = randomElectionTimeout();
    }

    // ---- helpers ----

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

    private void stepDown(int newTerm) {
        currentTerm = newTerm;
        state = NodeState.FOLLOWER;
        votedFor = null;
        votesReceived = new HashSet<>();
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

    // ---- driven by the cluster's clock ----

    public void tick() {
        if (state == NodeState.LEADER) {
            heartbeatElapsed++;
            if (heartbeatElapsed >= heartbeatInterval) {
                heartbeatElapsed = 0;
                sendAppendEntriesToAll();
            }
        } else {
            electionElapsed++;
            if (electionElapsed >= electionTimeout) {
                startElection();
            }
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

    private void becomeLeader() {
        state = NodeState.LEADER;
        leaderId = id;
        nextIndex.clear();
        matchIndex.clear();
        for (int p : peerIds) {
            nextIndex.put(p, log.size());
            matchIndex.put(p, -1);
        }
        heartbeatElapsed = 0;
        sendAppendEntriesToAll();
    }

    private void sendAppendEntriesToAll() {
        for (int peer : peerIds) {
            sendAppendEntriesTo(peer);
        }
    }

    private void sendAppendEntriesTo(int peer) {
        int nextIdx = nextIndex.getOrDefault(peer, log.size());
        int prevIndex = nextIdx - 1;
        int prevTerm = prevIndex >= 0 ? log.get(prevIndex).term() : 0;
        List<LogEntry> entries = new ArrayList<>(log.subList(nextIdx, log.size()));

        AppendEntries request = new AppendEntries(currentTerm, id, prevIndex, prevTerm, entries, commitIndex);
        Object response = send.apply(peer, request);
        if (response != null) {
            handleAppendEntriesResponse(peer, (AppendEntriesResponse) response);
        }
    }

    // ---- RPC handlers (called by the network when a message is delivered) ----

    public RequestVoteResponse handleRequestVote(RequestVote req) {
        if (req.term() > currentTerm) {
            stepDown(req.term());
        }

        boolean grant = false;
        boolean logOk = req.lastLogTerm() > lastLogTerm()
                || (req.lastLogTerm() == lastLogTerm() && req.lastLogIndex() >= lastLogIndex());

        if (req.term() >= currentTerm
                && (votedFor == null || votedFor.equals(req.candidateId()))
                && logOk) {
            grant = true;
            votedFor = req.candidateId();
            resetElectionTimer();
        }

        return new RequestVoteResponse(currentTerm, grant, id);
    }

    private void handleRequestVoteResponse(RequestVoteResponse resp) {
        if (resp.term() > currentTerm) {
            stepDown(resp.term());
            return;
        }
        if (state != NodeState.CANDIDATE || resp.term() != currentTerm) {
            return;
        }
        if (resp.voteGranted()) {
            votesReceived.add(resp.voterId());
            int majority = (peerIds.size() + 1) / 2 + 1;
            if (votesReceived.size() >= majority) {
                becomeLeader();
            }
        }
    }

    public AppendEntriesResponse handleAppendEntries(AppendEntries req) {
        if (req.term() < currentTerm) {
            return new AppendEntriesResponse(currentTerm, false, id, -1);
        }

        if (req.term() > currentTerm) {
            stepDown(req.term());
        }
        state = NodeState.FOLLOWER;
        leaderId = req.leaderId();
        resetElectionTimer();

        // Log consistency check.
        if (req.prevLogIndex() >= 0) {
            if (log.size() <= req.prevLogIndex()) {
                return new AppendEntriesResponse(currentTerm, false, id, -1);
            }
            if (log.get(req.prevLogIndex()).term() != req.prevLogTerm()) {
                // Conflicting entry: drop it and everything after so the
                // leader's version can overwrite it.
                truncateLog(req.prevLogIndex());
                return new AppendEntriesResponse(currentTerm, false, id, -1);
            }
        }

        // Append new entries, truncating on the first conflict.
        int insertAt = req.prevLogIndex() + 1;
        for (int i = 0; i < req.entries().size(); i++) {
            int idx = insertAt + i;
            LogEntry entry = req.entries().get(i);
            if (idx < log.size()) {
                if (log.get(idx).term() != entry.term()) {
                    truncateLog(idx);
                    log.add(entry);
                }
            } else {
                log.add(entry);
            }
        }

        if (req.leaderCommit() > commitIndex) {
            commitIndex = Math.min(req.leaderCommit(), log.size() - 1);
            applyCommitted();
        }

        return new AppendEntriesResponse(currentTerm, true, id, log.size() - 1);
    }

    private void truncateLog(int keepBeforeIndex) {
        while (log.size() > keepBeforeIndex) {
            log.remove(log.size() - 1);
        }
    }

    private void handleAppendEntriesResponse(int peer, AppendEntriesResponse resp) {
        if (resp.term() > currentTerm) {
            stepDown(resp.term());
            return;
        }
        if (state != NodeState.LEADER) {
            return;
        }

        if (resp.success()) {
            matchIndex.put(peer, resp.matchIndex());
            nextIndex.put(peer, resp.matchIndex() + 1);
            advanceCommitIndex();
        } else {
            nextIndex.put(peer, Math.max(0, nextIndex.getOrDefault(peer, log.size()) - 1));
        }
    }

    private void advanceCommitIndex() {
        // A new commit index N is valid if a majority of nodes (including
        // self) have replicated it AND log[N] was written in the current
        // term (the Raft safety rule that prevents committing old-term
        // entries indirectly).
        for (int n = log.size() - 1; n > commitIndex; n--) {
            if (log.get(n).term() != currentTerm) {
                continue;
            }
            int replicated = 1;
            for (int p : peerIds) {
                if (matchIndex.getOrDefault(p, -1) >= n) {
                    replicated++;
                }
            }
            int majority = (peerIds.size() + 1) / 2 + 1;
            if (replicated >= majority) {
                commitIndex = n;
                applyCommitted();
                break;
            }
        }
    }

    private void applyCommitted() {
        while (lastApplied < commitIndex) {
            lastApplied++;
            applyCommand.accept(log.get(lastApplied).command());
        }
    }

    // ---- client-facing API ----

    /**
     * Appends a command to the leader's log. Returns the log index it was
     * placed at. Throws if this node isn't currently the leader.
     */
    public int propose(Object command) {
        if (state != NodeState.LEADER) {
            throw new NotLeaderException(leaderId);
        }
        log.add(new LogEntry(currentTerm, command));
        int index = log.size() - 1;
        matchIndex.put(id, index);
        sendAppendEntriesToAll();
        return index;
    }
}
