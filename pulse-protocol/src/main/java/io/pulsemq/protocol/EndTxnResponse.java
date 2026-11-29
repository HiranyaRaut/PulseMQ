package io.pulsemq.protocol;

import io.netty.buffer.ByteBuf;
import io.pulsemq.common.ErrorCode;

public record EndTxnResponse(
        ResponseHeader header,
        ErrorCode errorCode
) implements PulseResponse {

    @Override
    public void writeBody(ByteBuf out) {
        out.writeShort(errorCode.code());
    }

    public static EndTxnResponse readFrom(ResponseHeader header, ByteBuf in) {
        short code = in.readShort();
        return new EndTxnResponse(header, ErrorCode.fromCode(code));
    }
}
