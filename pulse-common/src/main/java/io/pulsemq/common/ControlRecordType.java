package io.pulsemq.common;

/**
 * Control record types used in transaction markers.
 */
public enum ControlRecordType {
    ABORT((short) 0),
    COMMIT((short) 1),
    UNKNOWN((short) -1);

    private final short id;

    ControlRecordType(short id) {
        this.id = id;
    }

    public short id() {
        return id;
    }

    public static ControlRecordType fromId(short id) {
        for (ControlRecordType type : values()) {
            if (type.id == id) {
                return type;
            }
        }
        return UNKNOWN;
    }
}
