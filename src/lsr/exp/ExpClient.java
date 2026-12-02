package lsr.exp;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ConnectException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import lsr.common.PID;

/**
 * One client session towards a JPaxos cluster: a TCP connection to one replica
 * with at most one outstanding request. On any error or timeout the connection
 * is closed (so a late reply can never be matched to a later request) and the
 * shared {@link Target} advances to the next replica; the next call opens a
 * fresh connection (new 'T' handshake, new client id).
 * <p>
 * A session is used by one thread at a time.
 */
public final class ExpClient {

    /** Failover state shared by sessions: index of the replica to connect to. */
    public static final class Target {
        private final AtomicInteger current;
        private final int n;

        public Target(int start, int n) {
            this.current = new AtomicInteger(Math.floorMod(start, n));
            this.n = n;
        }

        public int current() {
            return current.get();
        }

        /** Advances to the next replica iff nobody else already did. */
        public void advanceFrom(int failedIdx) {
            current.compareAndSet(failedIdx, (failedIdx + 1) % n);
        }
    }

    public enum Status {
        SUCCESS("success"), TIMEOUT("timeout"), FAIL("fail");
        public final String text;

        Status(String t) {
            text = t;
        }
    }

    public static final class Result {
        public final Status status;
        public final String errorType;
        public final byte[] value;
        public final int replicaIdx;

        Result(Status status, String errorType, byte[] value, int replicaIdx) {
            this.status = status;
            this.errorType = errorType == null ? "" : errorType;
            this.value = value;
            this.replicaIdx = replicaIdx;
        }
    }

    private final List<PID> replicas;
    private final Target target;

    private Socket socket;
    private InputStream in;
    private OutputStream out;
    private ByteBuffer rbuf = ByteBuffer.allocate(64 * 1024);
    private long clientId;
    private int seq;
    private int connectedIdx = -1;

    public ExpClient(List<PID> replicas, Target target) {
        this.replicas = replicas;
        this.target = target;
    }

    public PID currentReplica() {
        return replicas.get(target.current());
    }

    /** Opens the connection now if there is none (errors are swallowed). */
    public void warmUp(long timeoutMs) {
        long deadline = System.nanoTime() + timeoutMs * 1_000_000L;
        try {
            ensureConnected(deadline, socket != null ? connectedIdx : target.current());
        } catch (IOException e) {
            closeQuietly();
        }
    }

    /**
     * Sends one command and waits for the reply until the deadline
     * (System.nanoTime based).
     */
    public Result call(byte[] command, long deadlineNanos) {
        int idx = socket != null ? connectedIdx : target.current();
        try {
            ensureConnected(deadlineNanos, idx);
            seq++;
            ByteBuffer frame = ExpCodec.encodeRequest(clientId, seq, command);
            out.write(frame.array(), 0, frame.limit());
            out.flush();
            rbuf.clear();
            rbuf.flip();
            while (true) {
                ExpCodec.ClientReplyFrame f = ExpCodec.tryDecodeClientReply(rbuf);
                if (f != null) {
                    if (f.result != ExpCodec.REPLY_OK) {
                        fail(idx);
                        return new Result(Status.FAIL, "reply_" + f.result, null, idx);
                    }
                    if (f.sequenceId != seq || f.clientId != clientId) {
                        fail(idx);
                        return new Result(Status.FAIL, "reply_mismatch", null, idx);
                    }
                    return new Result(Status.SUCCESS, "", f.value, idx);
                }
                setTimeout(deadlineNanos);
                rbuf.compact();
                int n = in.read(rbuf.array(), rbuf.position(), rbuf.remaining());
                if (n < 0)
                    throw new EOFException("replica closed connection");
                rbuf.position(rbuf.position() + n);
                rbuf.flip();
            }
        } catch (SocketTimeoutException e) {
            fail(idx);
            return new Result(Status.TIMEOUT, "timeout", null, idx);
        } catch (ConnectException e) {
            fail(idx);
            return new Result(Status.FAIL, "connect", null, idx);
        } catch (EOFException e) {
            fail(idx);
            return new Result(Status.FAIL, "eof", null, idx);
        } catch (IOException e) {
            fail(idx);
            return new Result(Status.FAIL, "io", null, idx);
        } catch (RuntimeException e) {
            fail(idx);
            return new Result(Status.FAIL, "protocol", null, idx);
        }
    }

    public void close() {
        closeQuietly();
    }

    private void fail(int idx) {
        closeQuietly();
        target.advanceFrom(idx);
    }

    private void closeQuietly() {
        Socket s = socket;
        socket = null;
        in = null;
        out = null;
        connectedIdx = -1;
        if (s != null) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
        }
    }

    private static int remainingMs(long deadlineNanos) throws SocketTimeoutException {
        long ms = (deadlineNanos - System.nanoTime()) / 1_000_000L;
        if (ms <= 0)
            throw new SocketTimeoutException("deadline");
        return (int) Math.min(ms, Integer.MAX_VALUE);
    }

    private void setTimeout(long deadlineNanos) throws IOException {
        socket.setSoTimeout(remainingMs(deadlineNanos));
    }

    private void ensureConnected(long deadlineNanos, int idx) throws IOException {
        if (socket != null)
            return;
        PID pid = replicas.get(idx);
        Socket s = new Socket();
        try {
            s.setTcpNoDelay(true);
            s.connect(new InetSocketAddress(pid.getHostname(), pid.getClientPort()),
                    remainingMs(deadlineNanos));
            s.setSoTimeout(remainingMs(deadlineNanos));
            InputStream is = s.getInputStream();
            OutputStream os = s.getOutputStream();
            os.write(new byte[] {ExpCodec.REQUEST_NEW_ID});
            os.flush();
            byte[] id = new byte[8];
            int got = 0;
            while (got < 8) {
                s.setSoTimeout(remainingMs(deadlineNanos));
                int n = is.read(id, got, 8 - got);
                if (n < 0)
                    throw new EOFException("replica closed during client id init");
                got += n;
            }
            this.clientId = ByteBuffer.wrap(id).getLong();
            this.seq = 0;
            this.socket = s;
            this.in = is;
            this.out = os;
            this.connectedIdx = idx;
        } catch (IOException e) {
            try {
                s.close();
            } catch (IOException ignored) {
            }
            throw e;
        }
    }
}
