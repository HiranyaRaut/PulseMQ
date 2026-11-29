package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;

public record InitProducerIdRequest(
        RequestHeader header,
        String transactionalId,
        int transactionTimeoutMs
) implements PulseRequest {

    @Override
    public void writeBody(ByteBuf out) {
        if (transactionalId == null) {
            out.writeShort(-1);
        } else {
            byte[] bytes = transactionalId.getBytes(StandardCharsets.UTF_8);
            out.writeShort(bytes.length);
            out.writeBytes(bytes);
        }
        out.writeInt(transactionTimeoutMs);
    }

    public static InitProducerIdRequest readFrom(RequestHeader header, ByteBuf in) {
        short len = in.readShort();
        String txId = null;
        if (len >= 0) {
            byte[] bytes = new byte[len];
            in.readBytes(bytes);
            txId = new String(bytes, StandardCharsets.UTF_8);
        }
        int timeoutMs = in.readInt();
        return new InitProducerIdRequest(header, txId, timeoutMs);
    }
}
