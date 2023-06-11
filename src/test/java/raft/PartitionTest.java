package raft;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PartitionTest {

    private static Cluster makeKvCluster(int n, long seed) {
        return new Cluster(List.of(0, 1, 2, 3, 4).subList(0, n), ReplicatedKVStore::new, seed);
    }

    @Test
    void writesDuringMinorityPartitionDoNotCommit() {
        Cluster cluster = makeKvCluster(5, 4);
        RaftNode leader = cluster.runUntilLeaderElected();

        List<Integer> nodeIds = List.copyOf(cluster.nodes.keySet());
        int otherInLeaderGroup = nodeIds.stream().filter(i -> i != leader.id).findFirst().orElseThrow();
        List<Integer> leaderGroup = List.of(leader.id, otherInLeaderGroup); // leader + 1 = minority
        List<Integer> majorityGroup = nodeIds.stream()
                .filter(i -> !leaderGroup.contains(i)).toList();

        cluster.partition(leaderGroup, majorityGroup);

        // The old leader still thinks it's the leader (hasn't heard a higher
        // term yet) but can no longer reach a majority, so its write must
        // not commit.
        int commitIndexBefore = leader.getCommitIndex();
        try {
            ReplicatedKVStore.proposePut(leader, "orphaned", "write");
        } catch (NotLeaderException e) {
            // Also acceptable if it already stepped down by this point.
        }

        for (int i = 0; i < 10; i++) {
            cluster.tick();
        }

        assertTrue(leader.getCommitIndex() == commitIndexBefore || !leader.isLeader());
    }

    @Test
    void clusterRecoversAndConvergesAfterPartitionHeals() {
        Cluster cluster = makeKvCluster(5, 5);
        RaftNode leader = cluster.runUntilLeaderElected();
        ReplicatedKVStore.proposePut(leader, "before", "partition");
        for (int i = 0; i < 10; i++) {
            cluster.tick();
        }

        List<Integer> nodeIds = List.copyOf(cluster.nodes.keySet());
        List<Integer> groupA = nodeIds.subList(0, 2);
        List<Integer> groupB = nodeIds.subList(2, nodeIds.size());
        cluster.partition(groupA, groupB);
        for (int i = 0; i < 30; i++) {
            cluster.tick();
        }

        cluster.heal();
        for (int i = 0; i < 30; i++) {
            cluster.tick();
        }

        // After healing, the cluster must converge back to exactly one leader.
        assertEquals(1, cluster.leaders().size());
        RaftNode newLeader = cluster.leaders().get(0);

        ReplicatedKVStore.proposePut(newLeader, "after", "heal");
        for (int i = 0; i < 10; i++) {
            cluster.tick();
        }

        for (int nodeId : cluster.nodes.keySet()) {
            ReplicatedKVStore sm = cluster.stateMachines.get(nodeId);
            assertEquals("partition", sm.get("before"));
            assertEquals("heal", sm.get("after"));
        }
    }
}
