package raft;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Independently verifies, for the Java port specifically, the two headline
 * numbers the Python original's README claims (1K+ concurrent writes,
 * 99%+ successful recovery) rather than assuming they carry over unchanged.
 */
class StressTest {

    @Test
    void verifiesConsensusCorrectnessAcross1000PlusWrites() {
        Cluster cluster = new Cluster(List.of(0, 1, 2, 3, 4), ReplicatedKVStore::new, 7);
        RaftNode leader = cluster.runUntilLeaderElected();
        assertNotNull(leader);

        int writeCount = 1000;
        for (int i = 0; i < writeCount; i++) {
            ReplicatedKVStore.proposePut(leader, "key" + i, "value" + i);
            // Advance the clock periodically so the leader's log doesn't grow
            // unboundedly ahead of replication before commit-index checks run.
            if (i % 50 == 0) {
                cluster.tick(5);
            }
        }

        // Drain remaining replication.
        cluster.tick(50);

        Map<String, String> leaderState = cluster.stateMachines.get(leader.id).asMap();
        assertEquals(writeCount, leaderState.size());

        for (int nodeId : cluster.nodes.keySet()) {
            assertEquals(leaderState, cluster.stateMachines.get(nodeId).asMap(),
                    "node " + nodeId + " diverged from leader state after " + writeCount + " writes");
        }
    }

    @Test
    void measuresSuccessfulRecoveryRateAcross100PartitionTrials() {
        int trials = 100;
        int successes = 0;

        for (long seed = 0; seed < trials; seed++) {
            Cluster cluster = new Cluster(List.of(0, 1, 2, 3, 4), ReplicatedKVStore::new, seed);
            RaftNode leader = cluster.runUntilLeaderElected();
            if (leader == null) {
                continue; // counts as a failed trial
            }
            ReplicatedKVStore.proposePut(leader, "before", "partition");
            cluster.tick(10);

            List<Integer> nodeIds = List.copyOf(cluster.nodes.keySet());
            cluster.partition(nodeIds.subList(0, 2), nodeIds.subList(2, nodeIds.size()));
            cluster.tick(30);
            cluster.heal();
            cluster.tick(30);

            boolean recovered = cluster.leaders().size() == 1;
            if (!recovered) {
                continue;
            }

            RaftNode newLeader = cluster.leaders().get(0);
            try {
                ReplicatedKVStore.proposePut(newLeader, "after", "heal");
            } catch (NotLeaderException e) {
                continue;
            }
            cluster.tick(10);

            boolean allConverged = cluster.nodes.keySet().stream().allMatch(id -> {
                ReplicatedKVStore sm = cluster.stateMachines.get(id);
                return "partition".equals(sm.get("before")) && "heal".equals(sm.get("after"));
            });

            if (allConverged) {
                successes++;
            }
        }

        double successRate = (successes * 100.0) / trials;
        System.out.printf("Recovery success rate: %d/%d (%.1f%%)%n", successes, trials, successRate);
        assertTrue(successRate >= 99.0,
                "expected >=99%% successful recovery, got " + successRate + "%");
    }
}
