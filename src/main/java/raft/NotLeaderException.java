package raft;

public class NotLeaderException extends RuntimeException {
    private final Integer knownLeader;

    public NotLeaderException(Integer knownLeader) {
        super("not the leader; last known leader is " + knownLeader);
        this.knownLeader = knownLeader;
    }

    public Integer getKnownLeader() {
        return knownLeader;
    }
}
