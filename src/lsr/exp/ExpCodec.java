package lsr.exp;

import java.nio.ByteBuffer;

/**
 * Raw JPaxos client protocol codec (TCP to the replica's clientPort).
 * <p>
 * Ported from <code>lsr.paxos.test.etcdstyle.EtcdStyleProtocolCodec</code> in
 * the JPaxos_dynatune_fork repository (same project, LGPL); the original file
 * carries no separate license header.
 * <p>
 * Wire format: the client first sends one byte 'T' and reads an 8-byte client
 * id. A request is <code>[int type=0][long clientId][int seq][int len][value]</code>.
 * A reply is <code>[int result][int len][body]</code>; for result OK the body is
 * <code>[long clientId][int seq][int valueLen][value]</code> (lsr.common.Reply).
 * Unlike the original in the fork, the decoder strips the inner valueLen so
 * {@link ClientReplyFrame#value} is exactly the service reply.
 */
public final class ExpCodec {
    public static final byte REQUEST_NEW_ID = (byte) 'T';
    public static final int COMMAND_REQUEST = 0;
    public static final int REPLY_OK = 0;
    public static final int REPLY_NACK = 1;
    public static final int REPLY_REDIRECT = 2;
    public static final int REPLY_RECONNECT = 3;

    private static final int CLIENT_COMMAND_HEADER_SIZE = 4 + 8 + 4 + 4;
    private static final int CLIENT_REPLY_HEADER_SIZE = 4 + 4;
    // body of an OK reply is lsr.common.Reply: long clientId, int seq, int len, value
    private static final int REPLY_VALUE_HEADER_SIZE = 8 + 4 + 4;

    private ExpCodec() {}

    public static ByteBuffer encodeRequest(long clientId, int sequenceId, byte[] value) {
        ByteBuffer buffer = ByteBuffer.allocate(CLIENT_COMMAND_HEADER_SIZE + value.length);
        buffer.putInt(COMMAND_REQUEST);
        buffer.putLong(clientId);
        buffer.putInt(sequenceId);
        buffer.putInt(value.length);
        buffer.put(value);
        buffer.flip();
        return buffer;
    }

    /**
     * Tries to decode one reply from the buffer (in read mode: position..limit
     * hold received bytes). Returns null and leaves the position unchanged if
     * the frame is incomplete.
     */
    public static ClientReplyFrame tryDecodeClientReply(ByteBuffer buffer) {
        if (buffer.remaining() < CLIENT_REPLY_HEADER_SIZE) {
            return null;
        }

        buffer.mark();
        int result = buffer.getInt();
        int valueLength = buffer.getInt();
        if (valueLength < 0) {
            throw new IllegalStateException("Negative reply length: " + valueLength);
        }
        if (buffer.remaining() < valueLength) {
            buffer.reset();
            return null;
        }

        byte[] value = new byte[valueLength];
        buffer.get(value);

        long clientId = -1;
        int sequenceId = -1;
        if (result == REPLY_OK) {
            if (valueLength < REPLY_VALUE_HEADER_SIZE) {
                throw new IllegalStateException("Reply too short: " + valueLength);
            }
            ByteBuffer nested = ByteBuffer.wrap(value);
            clientId = nested.getLong();
            sequenceId = nested.getInt();
            int payloadLength = nested.getInt();
            if (payloadLength != nested.remaining()) {
                throw new IllegalStateException("Bad reply payload length: " + payloadLength
                                                + " (remaining " + nested.remaining() + ")");
            }
            byte[] payload = new byte[payloadLength];
            nested.get(payload);
            value = payload;
        }

        return new ClientReplyFrame(result, clientId, sequenceId, value);
    }

    /** Server-side encoding of an OK reply (used by tests). */
    public static ByteBuffer encodeOkClientReply(long clientId, int sequenceId, byte[] value) {
        ByteBuffer nested = ByteBuffer.allocate(REPLY_VALUE_HEADER_SIZE + value.length);
        nested.putLong(clientId);
        nested.putInt(sequenceId);
        nested.putInt(value.length);
        nested.put(value);
        nested.flip();

        ByteBuffer reply = ByteBuffer.allocate(CLIENT_REPLY_HEADER_SIZE + nested.remaining());
        reply.putInt(REPLY_OK);
        reply.putInt(nested.remaining());
        reply.put(nested);
        reply.flip();
        return reply;
    }

    public static final class ClientReplyFrame {
        public final int result;
        public final long clientId;
        public final int sequenceId;
        public final byte[] value;

        public ClientReplyFrame(int result, long clientId, int sequenceId, byte[] value) {
            this.result = result;
            this.clientId = clientId;
            this.sequenceId = sequenceId;
            this.value = value;
        }
    }
}
