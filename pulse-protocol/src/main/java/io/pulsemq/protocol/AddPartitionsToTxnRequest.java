package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;
import io.pulsemq.common.TopicPartition;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public record AddPartitionsToTxnRequest(
        RequestHeader header,
        String transactionalId,
        long producerId,
        short producerEpoch,
        List<TopicPartition> partitions
) implements PulseRequest {

    public AddPartitionsToTxnRequest {
        partitions = Collections.unmodifiableList(partitions);
    }

    @Override
    public void writeBody(ByteBuf out) {
        byte[] bytes = transactionalId.getBytes(StandardCharsets.UTF_8);
        out.writeShort(bytes.length);
        out.writeBytes(bytes);
        out.writeLong(producerId);
        out.writeShort(producerEpoch);
        out.writeInt(partitions.size());
        for (TopicPartition tp : partitions) {
            byte[] tBytes = tp.topic().getBytes(StandardCharsets.UTF_8);
            out.writeShort(tBytes.length);
            out.writeBytes(tBytes);
            out.writeInt(tp.partition());
        }
    }

    public static AddPartitionsToTxnRequest readFrom(RequestHeader header, ByteBuf in) {
        short len = in.readShort();
        byte[] bytes = new byte[len];
        in.readBytes(bytes);
        String txId = new String(bytes, StandardCharsets.UTF_8);

        long pid = in.readLong();
        short epoch = in.readShort();
        int count = in.readInt();
        List<TopicPartition> list = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            short tLen = in.readShort();
            byte[] tBytes = new byte[tLen];
            in.readBytes(tBytes);
            String topic = new String(tBytes, StandardCharsets.UTF_8);
            int part = in.readInt();
            list.add(new TopicPartition(topic, part));
        }
        return new AddPartitionsToTxnRequest(header, txId, pid, epoch, list);
    }
}
