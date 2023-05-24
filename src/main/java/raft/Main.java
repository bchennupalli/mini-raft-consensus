package raft;

import java.util.List;

/** Demo: elect a leader, replicate writes, partition the cluster, and heal it. */
public class Main {

    public static void main(String[] args) {
        Cluster cluster = new Cluster(List.of(0, 1, 2, 3, 4), ReplicatedKVStore::new, 42);

        RaftNode leader = cluster.runUntilLeaderElected();
        System.out.printf("Elected leader: node %d (term %d)%n", leader.id, leader.getCurrentTerm());

        ReplicatedKVStore.proposePut(leader, "status", "before-partition");
        cluster.tick(10);
        System.out.println("Replicated write. All nodes converged: "
                + cluster.nodes.keySet().stream()
                    .map(i -> cluster.stateMachines.get(i).get("status"))
                    .toList());

        List<Integer> others = cluster.nodes.keySet().stream().filter(i -> i != leader.id).toList();
        List<Integer> minority = others.subList(0, 2);
        List<Integer> majority = new java.util.ArrayList<>();
        majority.add(leader.id);
        majority.addAll(others.subList(2, others.size()));

        System.out.printf("%nPartitioning: leader's majority side %s | minority side %s%n", majority, minority);
        cluster.partition(majority, minority);
        cluster.tick(20);

        ReplicatedKVStore.proposePut(leader, "status", "during-partition");
        cluster.tick(10);
        System.out.println("Majority-side value: " + cluster.stateMachines.get(leader.id).get("status"));
        System.out.println("Minority-side value: " + cluster.stateMachines.get(minority.get(0)).get("status")
                + " (should still be the old value — the minority can't commit)");

        System.out.println("\nHealing partition...");
        cluster.heal();
        cluster.tick(30);
        RaftNode finalLeader = cluster.leaders().get(0);
        System.out.printf("Cluster reconverged around leader %d (term %d)%n",
                finalLeader.id, finalLeader.getCurrentTerm());
        System.out.println("All nodes now agree: "
                + cluster.nodes.keySet().stream()
                    .map(i -> cluster.stateMachines.get(i).get("status"))
                    .toList());
    }
}
