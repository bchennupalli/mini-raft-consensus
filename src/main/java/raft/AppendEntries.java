package raft;

import java.util.List;

/** AppendEntries RPC: used both for log replication and as a heartbeat (empty entries). */
public record AppendEntries(
        int term,
        int leaderId,
        int prevLogIndex,
        int prevLogTerm,
        List<LogEntry> entries,
        int leaderCommit) {
}
