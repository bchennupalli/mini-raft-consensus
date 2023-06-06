package raft;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReplicationTest {

    private static Cluster makeKvCluster(int n, long seed) {
        return new Cluster(List.of(0, 1, 2, 3, 4).subList(0, n), ReplicatedKVStore::new, seed);
    }

    private static Cluster makeKvCluster() {
        return makeKvCluster(5, 0);
    }

    @Test
    void committedWriteReplicatesToAllNodes() {
        Cluster cluster = makeKvCluster();
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);

        ReplicatedKVStore.proposePut(leader, "name", "bhaskar");

        // Let heartbeats carry the entry to followers and advance commit index.
        for (int i = 0; i < 10; i++) {
            cluster.tick();
        }

        for (Map.Entry<Integer, RaftNode> e : cluster.nodes.entrySet()) {
            assertTrue(e.getValue().getCommitIndex() >= 0);
            assertEquals("bhaskar", cluster.stateMachines.get(e.getKey()).get("name"));
        }
    }

    @Test
    void multipleWritesApplyInOrderOnEveryNode() {
        Cluster cluster = makeKvCluster();
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);

        ReplicatedKVStore.proposePut(leader, "a", "1");
        ReplicatedKVStore.proposePut(leader, "b", "2");
        ReplicatedKVStore.proposePut(leader, "a", "1-updated");
        ReplicatedKVStore.proposeDelete(leader, "b");

        for (int i = 0; i < 10; i++) {
            cluster.tick();
        }

        for (int nodeId : cluster.nodes.keySet()) {
            ReplicatedKVStore sm = cluster.stateMachines.get(nodeId);
            assertEquals("1-updated", sm.get("a"));
            assertNull(sm.get("b"));
        }
    }

    @Test
    void allNodesConvergeToIdenticalState() {
        Cluster cluster = makeKvCluster(5, 3);
        RaftNode leader = cluster.runUntilLeaderElected();
        for (int i = 0; i < 20; i++) {
            ReplicatedKVStore.proposePut(leader, "key" + i, "value" + i);
        }

        for (int i = 0; i < 15; i++) {
            cluster.tick();
        }

        List<Map<String, String>> snapshots = cluster.nodes.keySet().stream()
                .map(i -> cluster.stateMachines.get(i).asMap())
                .toList();
        Map<String, String> first = snapshots.get(0);
        for (Map<String, String> snapshot : snapshots) {
            assertEquals(first, snapshot);
        }
        assertEquals(20, first.size());
    }

    @Test
    void nonLeaderCannotPropose() {
        Cluster cluster = makeKvCluster();
        RaftNode leader = cluster.runUntilLeaderElected();
        RaftNode follower = cluster.nodes.values().stream()
                .filter(n -> n.id != leader.id).findFirst().orElseThrow();

        assertThrows(NotLeaderException.class, () -> ReplicatedKVStore.proposePut(follower, "x", "y"));
    }
}
