package io.pulsemq.common;

/**
 * Consumer read isolation level for transactional event streams.
 */
public enum IsolationLevel {
    READ_UNCOMMITTED((byte) 0),
    READ_COMMITTED((byte) 1);

    private final byte id;

    IsolationLevel(byte id) {
        this.id = id;
    }

    public byte id() {
        return id;
    }

    public static IsolationLevel fromId(byte id) {
        return id == 1 ? READ_COMMITTED : READ_UNCOMMITTED;
    }
}
