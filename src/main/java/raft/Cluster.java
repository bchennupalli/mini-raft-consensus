package raft;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * A deterministic, synchronous simulated network for a Raft cluster.
 *
 * <p>Messages are delivered as direct method calls rather than real sockets,
 * which makes the whole simulation single-threaded and reproducible: no
 * flaky timing, no real I/O. {@link #partition} lets a test cut a cluster
 * into disjoint groups so messages between them are silently dropped,
 * mirroring a real network partition.
 */
public class Cluster {

    private List<Set<Integer>> partitions = null; // null = fully connected
    public final Map<Integer, RaftNode> nodes = new LinkedHashMap<>();
    // Each node applies committed entries to its *own* state machine
    // instance, so tests can verify independent nodes actually converge to
    // the same state rather than trivially sharing one object.
    public final Map<Integer, ReplicatedKVStore> stateMachines = new LinkedHashMap<>();

    public Cluster(List<Integer> nodeIds, Supplier<ReplicatedKVStore> stateMachineFactory, long seed) {
        Random rng = new Random(seed);

        for (int nodeId : nodeIds) {
            List<Integer> peers = nodeIds.stream().filter(n -> n != nodeId).collect(Collectors.toList());
            ReplicatedKVStore stateMachine = stateMachineFactory != null ? stateMachineFactory.get() : null;
            stateMachines.put(nodeId, stateMachine);
            RaftNode node = new RaftNode(
                    nodeId,
                    peers,
                    this::send,
                    stateMachine != null ? stateMachine::apply : null,
                    5, 10, 2,
                    new Random(rng.nextLong()));
            nodes.put(nodeId, node);
        }
    }

    public Cluster(List<Integer> nodeIds, long seed) {
        this(nodeIds, null, seed);
    }

    private boolean connected(int a, int b) {
        if (partitions == null) {
            return true;
        }
        for (Set<Integer> group : partitions) {
            if (group.contains(a) && group.contains(b)) {
                return true;
            }
        }
        return false;
    }

    private Object send(int toId, Object message) {
        // Caller identity isn't needed by the handlers themselves (mirrors
        // the Python `_send(from_id, to_id, message)` signature, but the
        // "from" side is implicit here since each RaftNode calls its own
        // bound method reference).
        return route(toId, message);
    }

    private Object route(int toId, Object message) {
        RaftNode target = nodes.get(toId);
        if (message instanceof RequestVote rv) {
            if (!connected(rv.candidateId(), toId)) {
                return null;
            }
            return target.handleRequestVote(rv);
        } else if (message instanceof AppendEntries ae) {
            if (!connected(ae.leaderId(), toId)) {
                return null;
            }
            return target.handleAppendEntries(ae);
        }
        throw new IllegalArgumentException("unknown message type: " + message.getClass());
    }

    /** Splits the cluster into disjoint groups; nodes in different groups
     * can no longer exchange messages until {@link #heal()} is called. */
    public void partition(List<Integer>... groups) {
        List<Set<Integer>> parts = new ArrayList<>();
        for (List<Integer> g : groups) {
            parts.add(Set.copyOf(g));
        }
        this.partitions = parts;
    }

    public void heal() {
        this.partitions = null;
    }

    public void tick() {
        tick(1);
    }

    public void tick(int times) {
        for (int i = 0; i < times; i++) {
            for (RaftNode node : nodes.values()) {
                node.tick();
            }
        }
    }

    public RaftNode leader() {
        List<RaftNode> leaders = leaders();
        return leaders.size() == 1 ? leaders.get(0) : null;
    }

    /** Returns all nodes that currently believe they're the leader. Normally
     * at most one; can briefly be more across a healed partition until the
     * stale leader sees a higher term. */
    public List<RaftNode> leaders() {
        return nodes.values().stream().filter(RaftNode::isLeader).collect(Collectors.toList());
    }

    public RaftNode runUntilLeaderElected() {
        return runUntilLeaderElected(50);
    }

    public RaftNode runUntilLeaderElected(int maxTicks) {
        for (int i = 0; i < maxTicks; i++) {
            tick();
            RaftNode leader = leader();
            if (leader != null) {
                return leader;
            }
        }
        return null;
    }
}
