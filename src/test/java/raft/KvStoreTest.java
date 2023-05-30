package raft;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class KvStoreTest {

    @Test
    void putAndGet() {
        ReplicatedKVStore store = new ReplicatedKVStore();
        store.apply(new Object[]{"put", "a", "1"});
        assertEquals("1", store.get("a"));
    }

    @Test
    void putOverwritesExistingKey() {
        ReplicatedKVStore store = new ReplicatedKVStore();
        store.apply(new Object[]{"put", "a", "1"});
        store.apply(new Object[]{"put", "a", "2"});
        assertEquals("2", store.get("a"));
    }

    @Test
    void deleteRemovesKey() {
        ReplicatedKVStore store = new ReplicatedKVStore();
        store.apply(new Object[]{"put", "a", "1"});
        store.apply(new Object[]{"delete", "a"});
        assertNull(store.get("a"));
    }

    @Test
    void deleteMissingKeyIsNoop() {
        ReplicatedKVStore store = new ReplicatedKVStore();
        store.apply(new Object[]{"delete", "does-not-exist"}); // must not throw
        assertNull(store.get("does-not-exist"));
    }

    @Test
    void asMapReflectsAllAppliedCommands() {
        ReplicatedKVStore store = new ReplicatedKVStore();
        store.apply(new Object[]{"put", "a", "1"});
        store.apply(new Object[]{"put", "b", "2"});
        store.apply(new Object[]{"delete", "a"});
        assertEquals(Map.of("b", "2"), store.asMap());
    }
}
