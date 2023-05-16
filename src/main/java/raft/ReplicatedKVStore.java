package raft;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A replicated key-value store whose state machine is a Raft log.
 *
 * <p>Every node runs its own copy of the state machine and applies committed
 * log entries in the same order, so once an entry is committed, all nodes
 * converge on the same key-value state — this is the actual point of
 * consensus: it doesn't matter which node you read from once entries are
 * committed and applied, and only the current leader accepts new writes.
 */
public class ReplicatedKVStore {

    private final Map<String, String> data = new LinkedHashMap<>();

    /** Called once per committed log entry, in log order, on every node —
     * this is what makes the state machine "replicated". */
    public void apply(Object command) {
        Object[] parts = (Object[]) command;
        String op = (String) parts[0];
        switch (op) {
            case "put" -> data.put((String) parts[1], (String) parts[2]);
            case "delete" -> data.remove((String) parts[1]);
            default -> throw new IllegalArgumentException("unknown command: " + op);
        }
    }

    public String get(String key) {
        return data.get(key);
    }

    public Map<String, String> asMap() {
        return new LinkedHashMap<>(data);
    }

    public static int proposePut(RaftNode node, String key, String value) {
        if (!node.isLeader()) {
            throw new NotLeaderException(node.getLeaderId());
        }
        return node.propose(new Object[]{"put", key, value});
    }

    public static int proposeDelete(RaftNode node, String key) {
        if (!node.isLeader()) {
            throw new NotLeaderException(node.getLeaderId());
        }
        return node.propose(new Object[]{"delete", key});
    }
}
