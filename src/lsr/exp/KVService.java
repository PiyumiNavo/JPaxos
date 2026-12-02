package lsr.exp;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

import lsr.service.SimplifiedService;

/**
 * Minimal replicated key-value store used by the experiments.
 * <p>
 * Command: <code>[1 byte op 'P'|'G'][int keyLen][key]</code> followed, for
 * 'P', by <code>[int valLen][val]</code>. Reply: the value for 'G' (empty if
 * the key is absent), empty for 'P'. A malformed command yields an empty reply
 * (deterministically on all replicas) and does not change state.
 * <p>
 * Snapshot: <code>[int count]([int keyLen][key][int valLen][val])*</code>.
 * HashMapService (lsr.paxos.test) was not reused because it also starts a
 * sampling thread, replies to 'P' with the old value and throws on bad input.
 */
public class KVService extends SimplifiedService {
    private static final byte[] EMPTY = new byte[0];

    private HashMap<ByteBuffer, byte[]> map = new HashMap<ByteBuffer, byte[]>();

    public static byte[] encodePut(byte[] key, byte[] val) {
        ByteBuffer bb = ByteBuffer.allocate(1 + 4 + key.length + 4 + val.length);
        bb.put((byte) 'P').putInt(key.length).put(key).putInt(val.length).put(val);
        return bb.array();
    }

    public static byte[] encodeGet(byte[] key) {
        ByteBuffer bb = ByteBuffer.allocate(1 + 4 + key.length);
        bb.put((byte) 'G').putInt(key.length).put(key);
        return bb.array();
    }

    @Override
    protected byte[] execute(byte[] value) {
        try {
            ByteBuffer bb = ByteBuffer.wrap(value);
            byte op = bb.get();
            int keyLen = bb.getInt();
            if (keyLen < 0 || keyLen > bb.remaining())
                return EMPTY;
            byte[] key = new byte[keyLen];
            bb.get(key);
            if (op == 'G') {
                byte[] v = map.get(ByteBuffer.wrap(key));
                return v == null ? EMPTY : v;
            } else if (op == 'P') {
                int valLen = bb.getInt();
                if (valLen < 0 || valLen > bb.remaining())
                    return EMPTY;
                byte[] v = new byte[valLen];
                bb.get(v);
                map.put(ByteBuffer.wrap(key), v);
                return EMPTY;
            }
            return EMPTY;
        } catch (java.nio.BufferUnderflowException e) {
            return EMPTY;
        }
    }

    @Override
    protected byte[] makeSnapshot() {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream();
            DataOutputStream dos = new DataOutputStream(baos);
            dos.writeInt(map.size());
            for (Map.Entry<ByteBuffer, byte[]> e : map.entrySet()) {
                byte[] k = e.getKey().array();
                dos.writeInt(k.length);
                dos.write(k);
                dos.writeInt(e.getValue().length);
                dos.write(e.getValue());
            }
            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    protected void updateToSnapshot(byte[] snapshot) {
        try {
            DataInputStream dis = new DataInputStream(new ByteArrayInputStream(snapshot));
            int size = dis.readInt();
            HashMap<ByteBuffer, byte[]> m = new HashMap<ByteBuffer, byte[]>(Math.max(16, size * 2));
            for (; size > 0; size--) {
                byte[] k = new byte[dis.readInt()];
                dis.readFully(k);
                byte[] v = new byte[dis.readInt()];
                dis.readFully(v);
                m.put(ByteBuffer.wrap(k), v);
            }
            if (dis.available() != 0)
                throw new IllegalArgumentException("data past snapshot");
            map = m;
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    /** Number of stored keys (for tests). */
    public int size() {
        return map.size();
    }
}
