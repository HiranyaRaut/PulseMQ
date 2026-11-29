package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;
import io.pulsemq.common.ErrorCode;
import io.pulsemq.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public record AddPartitionsToTxnResponse(
        ResponseHeader header,
        Map<TopicPartition, ErrorCode> errors
) implements PulseResponse {

    public AddPartitionsToTxnResponse {
        errors = Collections.unmodifiableMap(errors);
    }

    @Override
    public void writeBody(ByteBuf out) {
        out.writeInt(errors.size());
        for (Map.Entry<TopicPartition, ErrorCode> entry : errors.entrySet()) {
            TopicPartition tp = entry.getKey();
            byte[] tBytes = tp.topic().getBytes(StandardCharsets.UTF_8);
            out.writeShort(tBytes.length);
            out.writeBytes(tBytes);
            out.writeInt(tp.partition());
            out.writeShort(entry.getValue().code());
        }
    }

    public static AddPartitionsToTxnResponse readFrom(ResponseHeader header, ByteBuf in) {
        int count = in.readInt();
        Map<TopicPartition, ErrorCode> map = new HashMap<>(count);
        for (int i = 0; i < count; i++) {
            short tLen = in.readShort();
            byte[] tBytes = new byte[tLen];
            in.readBytes(tBytes);
            String topic = new String(tBytes, StandardCharsets.UTF_8);
            int part = in.readInt();
            short err = in.readShort();
            map.put(new TopicPartition(topic, part), ErrorCode.fromCode(err));
        }
        return new AddPartitionsToTxnResponse(header, map);
    }
}
