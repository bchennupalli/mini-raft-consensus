package raft;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class StabilityTest {

    @Test
    void electionSucceedsAcross200RandomizedSeeds() {
        for (long seed = 0; seed < 200; seed++) {
            Cluster cluster = new Cluster(List.of(0, 1, 2, 3, 4), seed);
            RaftNode leader = cluster.runUntilLeaderElected(50);
            assertNotNull(leader, "election failed to converge for seed " + seed);
        }
    }
}
