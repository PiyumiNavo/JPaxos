package lsr.exp;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

import java.nio.charset.StandardCharsets;

import org.junit.Test;

import lsr.paxos.replica.SnapshotListener;

public class KVServiceTest {
    private static byte[] b(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    @Test
    public void putThenGet() {
        KVService s = new KVService();
        assertArrayEquals(new byte[0], s.execute(KVService.encodePut(b("k1"), b("v1")), 0));
        assertArrayEquals(b("v1"), s.execute(KVService.encodeGet(b("k1")), 1));
    }

    @Test
    public void getMissingKeyIsEmpty() {
        KVService s = new KVService();
        assertArrayEquals(new byte[0], s.execute(KVService.encodeGet(b("nope")), 0));
    }

    @Test
    public void putOverwrites() {
        KVService s = new KVService();
        s.execute(KVService.encodePut(b("k"), b("a")), 0);
        s.execute(KVService.encodePut(b("k"), b("b")), 1);
        assertArrayEquals(b("b"), s.execute(KVService.encodeGet(b("k")), 2));
        assertEquals(1, s.size());
    }

    @Test
    public void commandWireFormat() {
        byte[] cmd = KVService.encodePut(b("ab"), b("xyz"));
        assertArrayEquals(new byte[] {'P', 0, 0, 0, 2, 'a', 'b', 0, 0, 0, 3, 'x', 'y', 'z'}, cmd);
        assertArrayEquals(new byte[] {'G', 0, 0, 0, 2, 'a', 'b'}, KVService.encodeGet(b("ab")));
    }

    @Test
    public void malformedCommandsGiveEmptyReplyAndNoStateChange() {
        KVService s = new KVService();
        assertArrayEquals(new byte[0], s.execute(new byte[0], 0));
        assertArrayEquals(new byte[0], s.execute(new byte[] {'P', 0, 0, 0, 9, 'a'}, 1));
        assertArrayEquals(new byte[0], s.execute(new byte[] {'X', 0, 0, 0, 0}, 2));
        assertArrayEquals(new byte[0], s.execute(new byte[] {'P', 0, 0, 0, 1, 'a', 0, 0, 0, 5, 'v'}, 3));
        assertEquals(0, s.size());
    }

    @Test
    public void snapshotRoundTrip() {
        KVService src = new KVService();
        for (int i = 0; i < 100; i++)
            src.execute(KVService.encodePut(b("key" + i), b("value" + i)), i);

        final byte[][] snap = new byte[1][];
        final int[] nextSeq = new int[1];
        src.addSnapshotListener(new SnapshotListener() {
            public void onSnapshotMade(int nextRequestSeqNo, byte[] snapshot, byte[] response) {
                nextSeq[0] = nextRequestSeqNo;
                snap[0] = snapshot;
            }
        });
        src.forceSnapshot(0);
        assertEquals(100, nextSeq[0]);

        KVService dst = new KVService();
        dst.execute(KVService.encodePut(b("stale"), b("x")), 0);
        dst.updateToSnapshot(nextSeq[0], snap[0]);

        assertEquals(100, dst.size());
        for (int i = 0; i < 100; i++)
            assertArrayEquals(b("value" + i), dst.execute(KVService.encodeGet(b("key" + i)), 100 + i));
        assertArrayEquals(new byte[0], dst.execute(KVService.encodeGet(b("stale")), 300));
    }

    @Test
    public void emptySnapshotRoundTrip() {
        KVService src = new KVService();
        KVService dst = new KVService();
        dst.execute(KVService.encodePut(b("k"), b("v")), 0);
        dst.updateToSnapshot(src.makeSnapshot());
        assertEquals(0, dst.size());
    }
}
