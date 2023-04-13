package raft;

/** RequestVote RPC, sent by a candidate to gather votes. */
public record RequestVote(int term, int candidateId, int lastLogIndex, int lastLogTerm) {
}
