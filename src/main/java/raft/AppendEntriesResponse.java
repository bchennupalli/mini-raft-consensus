package raft;

public record AppendEntriesResponse(int term, boolean success, int followerId, int matchIndex) {
}
