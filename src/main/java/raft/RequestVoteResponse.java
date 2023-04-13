package raft;

public record RequestVoteResponse(int term, boolean voteGranted, int voterId) {
}
