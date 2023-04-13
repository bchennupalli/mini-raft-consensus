package raft;

/** A single entry in a Raft node's replicated log. */
public record LogEntry(int term, Object command) {
}
