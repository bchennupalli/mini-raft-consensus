package raft;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ElectionTest {

    private static Cluster makeCluster(int n, long seed) {
        return new Cluster(List.of(0, 1, 2, 3, 4).subList(0, n), seed);
    }

    private static Cluster makeCluster() {
        return makeCluster(5, 0);
    }

    @Test
    void singleLeaderElected() {
        Cluster cluster = makeCluster();
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);
        assertEquals(1, cluster.leaders().size());
    }

    @Test
    void allNodesAgreeOnTermAndLeaderAfterElection() {
        Cluster cluster = makeCluster();
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);

        for (RaftNode node : cluster.nodes.values()) {
            assertEquals(leader.getCurrentTerm(), node.getCurrentTerm());
            assertEquals(leader.id, node.getLeaderId());
        }
    }

    @Test
    void reelectionAfterLeaderPartitionedAway() {
        Cluster cluster = makeCluster(5, 1);
        RaftNode oldLeader = cluster.runUntilLeaderElected();
        assertNotNull(oldLeader);

        // Isolate the leader in its own partition; the remaining 4 nodes
        // still form a majority (4 of 5) and must elect a new leader.
        List<Integer> others = cluster.nodes.keySet().stream()
                .filter(n -> n != oldLeader.id).toList();
        cluster.partition(List.of(oldLeader.id), others);

        RaftNode newLeader = null;
        for (int i = 0; i < 50; i++) {
            cluster.tick();
            List<RaftNode> majorityLeaders = others.stream()
                    .map(cluster.nodes::get)
                    .filter(RaftNode::isLeader)
                    .toList();
            if (!majorityLeaders.isEmpty()) {
                newLeader = majorityLeaders.get(0);
                break;
            }
        }

        assertNotNull(newLeader);
        assertNotEquals(oldLeader.id, newLeader.id);
        assertTrue(newLeader.getCurrentTerm() > oldLeader.getCurrentTerm());
    }

    @Test
    void minorityPartitionCannotElectANewLeader() {
        Cluster cluster = makeCluster(5, 2);
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);

        // Build a minority of 2 that explicitly excludes the current leader,
        // so the minority consists only of followers with no way to reach a
        // majority of the cluster's votes.
        List<Integer> otherIds = cluster.nodes.keySet().stream()
                .filter(i -> i != leader.id).toList();
        List<Integer> minority = otherIds.subList(0, 2);
        List<Integer> majority = new java.util.ArrayList<>();
        majority.add(leader.id);
        majority.addAll(otherIds.subList(2, otherIds.size()));
        cluster.partition(minority, majority);

        for (int i = 0; i < 50; i++) {
            cluster.tick();
        }

        List<RaftNode> minorityLeaders = minority.stream()
                .map(cluster.nodes::get)
                .filter(RaftNode::isLeader)
                .toList();
        assertTrue(minorityLeaders.isEmpty(),
                "a 2-node minority must never elect a leader in a 5-node cluster");
    }
}
