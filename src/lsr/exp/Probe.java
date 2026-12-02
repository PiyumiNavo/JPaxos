package lsr.exp;

import java.io.BufferedWriter;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import lsr.common.Configuration;
import lsr.common.PID;

/**
 * Availability probe. Each stream (write, read_linearizable) issues one request
 * every <code>--interval-ms</code> regardless of replies, from a pool of
 * <code>max(64, ceil(2 * (1000/interval_ms) * timeout_ms/1000) + 16)</code> sessions
 * (or <code>--pool N</code>) with at most one outstanding request each. A failed or timed-out
 * session is closed and replaced by a fresh one (new handshake); the stream's
 * target replica then advances round-robin ("failover" mode). Results go to a
 * CSV, one row per request.
 * <p>
 * Usage: <code>--config paxos.properties --out probe.csv --duration-s N
 * [--interval-ms 10] [--timeout-ms 1000] [--pool N] [--streams write,read_linearizable]</code>
 */
public final class Probe {
    static final int MIN_POOL_SIZE = 64;
    static final String HEADER = "request_id,request_type,target_endpoint,client_mode,"
                                 + "send_ts_mono_ns,send_ts_wall,recv_ts_mono_ns,latency_ms,"
                                 + "status,error_type,served_by_member_id,raft_term";

    private final List<PID> replicas;
    private final BufferedWriter csv;
    private final long timeoutMs;
    private final long intervalMs;
    private final long durationNs;
    private final int poolSize;
    private final AtomicLong requestIds = new AtomicLong();
    private final AtomicLong lastAckedWrite = new AtomicLong(0);
    private final ExecutorService pool = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r, "probe-worker");
        t.setDaemon(true);
        return t;
    });
    // wall clock anchor so that send_ts_wall is consistent with the mono clock
    private final long anchorMonoNs = System.nanoTime();
    private final long anchorWallNs = System.currentTimeMillis() * 1_000_000L;

    /** Sessions per stream: enough for 2x the requests in flight at the timeout, plus 16. */
    static int defaultPoolSize(long intervalMs, long timeoutMs) {
        double perSec = 1000.0 / Math.max(1, intervalMs);
        int need = (int) Math.ceil(2 * perSec * timeoutMs / 1000.0) + 16;
        return Math.max(MIN_POOL_SIZE, need);
    }

    private Probe(List<PID> replicas, BufferedWriter csv, long timeoutMs, long intervalMs,
                  long durationSec, int poolSize) {
        this.replicas = replicas;
        this.csv = csv;
        this.timeoutMs = timeoutMs;
        this.intervalMs = intervalMs;
        this.durationNs = durationSec * 1_000_000_000L;
        this.poolSize = poolSize;
    }

    public static void main(String[] argv) throws Exception {
        ExpArgs a = new ExpArgs(argv);
        Configuration conf = new Configuration(a.str("config"));
        List<PID> replicas = conf.getProcesses();
        String[] streams = a.str("streams", "write,read_linearizable").split(",");
        try (BufferedWriter csv = new BufferedWriter(
                new OutputStreamWriter(new FileOutputStream(a.str("out")), StandardCharsets.UTF_8))) {
            csv.write(HEADER);
            csv.write('\n');
            long timeoutMs = a.num("timeout-ms", 1000);
            long intervalMs = a.num("interval-ms", 10);
            int poolSize = a.has("pool") ? (int) a.num("pool", MIN_POOL_SIZE)
                                         : defaultPoolSize(intervalMs, timeoutMs);
            System.err.println("Probe: pool=" + poolSize + " sessions per stream (interval-ms="
                               + intervalMs + ", timeout-ms=" + timeoutMs
                               + (a.has("pool") ? ", --pool override)" : ")"));
            Probe p = new Probe(replicas, csv, timeoutMs, intervalMs, a.num("duration-s", 60),
                    poolSize);
            p.run(streams);
        }
    }

    private void run(String[] streams) throws Exception {
        List<Thread> threads = new ArrayList<Thread>();
        List<Stream> all = new ArrayList<Stream>();
        int idx = 0;
        for (String s : streams) {
            String type = s.trim();
            if (!type.equals("write") && !type.equals("read_linearizable"))
                throw new IllegalArgumentException("Unknown stream: " + type);
            all.add(new Stream(type, idx++));
        }
        // pre-connect all sessions so that the run starts with a warm pool
        for (Stream s : all)
            s.warmUp();
        final long startNs = System.nanoTime();
        for (final Stream s : all) {
            Thread t = new Thread(() -> s.ticker(startNs), "probe-ticker-" + s.type);
            t.start();
            threads.add(t);
        }
        for (Thread t : threads)
            t.join();
        pool.shutdown();
        pool.awaitTermination(timeoutMs + 5000, TimeUnit.MILLISECONDS);
        for (Stream s : all)
            s.closeAll();
        synchronized (csv) {
            csv.flush();
        }
    }

    private final class Stream {
        final String type;
        final ExpClient.Target target;
        final ConcurrentLinkedQueue<ExpClient> idle = new ConcurrentLinkedQueue<ExpClient>();
        final List<ExpClient> sessions = new ArrayList<ExpClient>();
        final AtomicInteger inflight = new AtomicInteger();

        Stream(String type, int streamIdx) {
            this.type = type;
            // spread the streams over replicas initially
            this.target = new ExpClient.Target(streamIdx, replicas.size());
            for (int i = 0; i < poolSize; i++) {
                ExpClient c = new ExpClient(replicas, target);
                sessions.add(c);
                idle.add(c);
            }
        }

        void warmUp() throws InterruptedException {
            List<java.util.concurrent.Future<?>> fs = new ArrayList<java.util.concurrent.Future<?>>();
            for (final ExpClient c : sessions)
                fs.add(pool.submit(() -> c.warmUp(timeoutMs)));
            for (java.util.concurrent.Future<?> f : fs) {
                try {
                    f.get();
                } catch (java.util.concurrent.ExecutionException e) {
                    // ignore: sessions connect lazily
                }
            }
        }

        void closeAll() {
            for (ExpClient c : sessions)
                c.close();
        }

        void ticker(long startNs) {
            long next = startNs;
            long end = startNs + durationNs;
            long intervalNs = intervalMs * 1_000_000L;
            while (next < end) {
                long now = System.nanoTime();
                if (now < next) {
                    LockSupport.parkNanos(next - now);
                    continue;
                }
                issue();
                next += intervalNs;
            }
            // wait for outstanding requests of this stream
            long limit = System.nanoTime() + (timeoutMs + 2000) * 1_000_000L;
            while (inflight.get() > 0 && System.nanoTime() < limit)
                LockSupport.parkNanos(5_000_000L);
        }

        void issue() {
            final long id = requestIds.incrementAndGet();
            final long sendMono = System.nanoTime();
            final ExpClient c = idle.poll();
            if (c == null) {
                PID p = replicas.get(target.current());
                record(id, type, p, sendMono, System.nanoTime(), ExpClient.Status.FAIL,
                        "pool_exhausted");
                return;
            }
            final byte[] cmd;
            if (type.equals("write")) {
                byte[] key = ("/probe/write/" + id).getBytes(StandardCharsets.US_ASCII);
                cmd = KVService.encodePut(key, new byte[256]);
            } else {
                byte[] key = ("/probe/write/" + lastAckedWrite.get())
                        .getBytes(StandardCharsets.US_ASCII);
                cmd = KVService.encodeGet(key);
            }
            inflight.incrementAndGet();
            pool.execute(() -> {
                // on failure the session has already closed its socket and will
                // reconnect (new handshake) to the next replica on its next use
                ExpClient.Result r = c.call(cmd, sendMono + timeoutMs * 1_000_000L);
                long recv = System.nanoTime();
                if (r.status == ExpClient.Status.SUCCESS && type.equals("write")) {
                    long cur;
                    while ((cur = lastAckedWrite.get()) < id && !lastAckedWrite.compareAndSet(cur, id)) {
                    }
                }
                record(id, type, replicas.get(r.replicaIdx), sendMono, recv, r.status, r.errorType);
                idle.add(c);
                inflight.decrementAndGet();
            });
        }
    }

    private void record(long id, String type, PID endpoint, long sendMono, long recvMono,
                        ExpClient.Status status, String errorType) {
        long wallNs = anchorWallNs + (sendMono - anchorMonoNs);
        Instant inst = Instant.ofEpochSecond(wallNs / 1_000_000_000L, wallNs % 1_000_000_000L);
        String line = id + "," + type + "," + endpoint.getHostname() + ":" + endpoint.getClientPort()
                      + ",failover," + sendMono + "," + DateTimeFormatter.ISO_INSTANT.format(inst)
                      + "," + recvMono + ","
                      + String.format(Locale.ROOT, "%.3f", (recvMono - sendMono) / 1e6) + ","
                      + status.text + "," + errorType + ",,";
        try {
            synchronized (csv) {
                csv.write(line);
                csv.write('\n');
                csv.flush();
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
}
