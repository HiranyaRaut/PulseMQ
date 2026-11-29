package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;
import io.pulsemq.common.ErrorCode;

public record InitProducerIdResponse(
        ResponseHeader header,
        ErrorCode errorCode,
        long producerId,
        short producerEpoch
) implements PulseResponse {

    @Override
    public void writeBody(ByteBuf out) {
        out.writeShort(errorCode.code());
        out.writeLong(producerId);
        out.writeShort(producerEpoch);
    }

    public static InitProducerIdResponse readFrom(ResponseHeader header, ByteBuf in) {
        short code = in.readShort();
        long pid = in.readLong();
        short epoch = in.readShort();
        return new InitProducerIdResponse(header, ErrorCode.fromCode(code), pid, epoch);
    }
}
