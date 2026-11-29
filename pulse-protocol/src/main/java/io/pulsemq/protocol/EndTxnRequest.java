package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;

public record EndTxnRequest(
        RequestHeader header,
        String transactionalId,
        long producerId,
        short producerEpoch,
        boolean isCommit
) implements PulseRequest {

    @Override
    public void writeBody(ByteBuf out) {
        byte[] bytes = transactionalId.getBytes(StandardCharsets.UTF_8);
        out.writeShort(bytes.length);
        out.writeBytes(bytes);
        out.writeLong(producerId);
        out.writeShort(producerEpoch);
        out.writeBoolean(isCommit);
    }

    public static EndTxnRequest readFrom(RequestHeader header, ByteBuf in) {
        short len = in.readShort();
        byte[] bytes = new byte[len];
        in.readBytes(bytes);
        String txId = new String(bytes, StandardCharsets.UTF_8);

        long pid = in.readLong();
        short epoch = in.readShort();
        boolean commit = in.readBoolean();
        return new EndTxnRequest(header, txId, pid, epoch, commit);
    }
}
