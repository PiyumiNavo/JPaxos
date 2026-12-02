package lsr.exp;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;

import java.nio.ByteBuffer;

import org.junit.Test;

import lsr.common.ClientCommand;
import lsr.common.ClientReply;
import lsr.common.ClientRequest;
import lsr.common.Reply;
import lsr.common.RequestId;

public class ExpCodecTest {

    @Test
    public void requestLayout() {
        byte[] value = {9, 8, 7};
        ByteBuffer bb = ExpCodec.encodeRequest(0x0102030405060708L, 42, value);
        assertEquals(4 + 8 + 4 + 4 + 3, bb.remaining());
        assertEquals(0, bb.getInt());
        assertEquals(0x0102030405060708L, bb.getLong());
        assertEquals(42, bb.getInt());
        assertEquals(3, bb.getInt());
        byte[] got = new byte[3];
        bb.get(got);
        assertArrayEquals(value, got);
    }

    @Test
    public void requestIsUnderstoodByServerSideParser() {
        byte[] value = KVService.encodePut(new byte[] {1, 2}, new byte[] {3});
        ByteBuffer bb = ExpCodec.encodeRequest(77L, 5, value);
        ClientCommand cmd = new ClientCommand(bb);
        ClientRequest req = cmd.getRequest();
        assertEquals(ClientCommand.CommandType.REQUEST, cmd.getCommandType());
        assertEquals(new RequestId(77L, 5), req.getRequestId());
        assertArrayEquals(value, req.getValue());
    }

    @Test
    public void okReplyRoundTrip() {
        byte[] payload = {1, 2, 3, 4};
        ByteBuffer bb = ExpCodec.encodeOkClientReply(11L, 6, payload);
        ExpCodec.ClientReplyFrame f = ExpCodec.tryDecodeClientReply(bb);
        assertNotNull(f);
        assertEquals(ExpCodec.REPLY_OK, f.result);
        assertEquals(11L, f.clientId);
        assertEquals(6, f.sequenceId);
        assertArrayEquals(payload, f.value);
        assertEquals(0, bb.remaining());
    }

    @Test
    public void emptyPayloadReply() {
        ExpCodec.ClientReplyFrame f = ExpCodec.tryDecodeClientReply(
                ExpCodec.encodeOkClientReply(1L, 2, new byte[0]));
        assertEquals(0, f.value.length);
        assertEquals(2, f.sequenceId);
    }

    @Test
    public void incompleteFrameIsNotConsumed() {
        ByteBuffer full = ExpCodec.encodeOkClientReply(11L, 6, new byte[] {1, 2, 3});
        for (int cut = 0; cut < full.limit(); cut++) {
            ByteBuffer part = ByteBuffer.wrap(full.array(), 0, cut);
            assertNull("cut=" + cut, ExpCodec.tryDecodeClientReply(part));
            assertEquals(0, part.position());
        }
    }

    @Test
    public void twoFramesBackToBack() {
        ByteBuffer a = ExpCodec.encodeOkClientReply(1L, 1, new byte[] {1});
        ByteBuffer b = ExpCodec.encodeOkClientReply(1L, 2, new byte[] {2, 2});
        ByteBuffer both = ByteBuffer.allocate(a.remaining() + b.remaining());
        both.put(a).put(b).flip();
        assertEquals(1, ExpCodec.tryDecodeClientReply(both).sequenceId);
        assertEquals(2, ExpCodec.tryDecodeClientReply(both).sequenceId);
        assertNull(ExpCodec.tryDecodeClientReply(both));
    }

    @Test
    public void decodesRealServerReply() {
        // what ClientRequestManager sends: ClientReply(OK, Reply.toByteArray())
        Reply r = new Reply(new RequestId(33L, 9), new byte[] {5, 6});
        ByteBuffer bb = new ClientReply(ClientReply.Result.OK, r.toByteArray()).toByteBuffer();
        ExpCodec.ClientReplyFrame f = ExpCodec.tryDecodeClientReply(bb);
        assertEquals(ExpCodec.REPLY_OK, f.result);
        assertEquals(33L, f.clientId);
        assertEquals(9, f.sequenceId);
        assertArrayEquals(new byte[] {5, 6}, f.value);
    }

    @Test
    public void nonOkReplyKeepsRawBody() {
        ByteBuffer bb = new ClientReply(ClientReply.Result.RECONNECT, new byte[] {1}).toByteBuffer();
        ExpCodec.ClientReplyFrame f = ExpCodec.tryDecodeClientReply(bb);
        assertEquals(ExpCodec.REPLY_RECONNECT, f.result);
        assertArrayEquals(new byte[] {1}, f.value);
    }
}
