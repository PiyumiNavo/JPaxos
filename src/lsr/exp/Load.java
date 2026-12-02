package lsr.exp;

import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

import lsr.common.Configuration;
import lsr.common.PID;

/**
 * Closed-loop (one outstanding request per client), globally paced workload
 * generator, adapted from <code>EtcdStyleBenchmarkClient</code> in the
 * JPaxos_dynatune_fork repository. Each of the <code>--clients</code> workers owns
 * a session that fails over to the next replica on any error or timeout.
 * <p>
 * Usage: <code>--config F --rate R --duration-s N [--clients 16] [--read-pct 0]
 * [--key-space 10000] [--key-size 16] [--val-size 256] [--timeout-ms 2000]
 * [--out workload.json]</code>; or <code>--config F --preload K [--clients 16]
 * [--key-size 16] [--val-size 256] [--timeout-ms 2000]</code> which writes keys
 * 0..K-1 once and exits.
 */
public final class Load {

    /** Paced limiter: each acquire() reserves the next slot of a fixed schedule. */
    private static final class PacedLimiter {
        private final long intervalNs;
        private final AtomicLong nextNs;

        PacedLimiter(double rateRps, long startNs) {
            if (rateRps <= 0)
                throw new IllegalArgumentException("rate must be > 0");
            this.intervalNs = (long) Math.max(1, Math.floor(1_000_000_000.0 / rateRps));
            this.nextNs = new AtomicLong(startNs);
        }

        /** Returns the slot (nanoTime) the caller was granted, after waiting for it. */
        long acquire() {
            long slot = nextNs.getAndAdd(intervalNs);
            while (true) {
                long wait = slot - System.nanoTime();
                if (wait <= 0)
                    return slot;
                LockSupport.parkNanos(wait > 2_000_000L ? wait - 1_000_000L : wait);
            }
        }
    }

    private static final class WorkerStats {
        long sent, success, timeout, error;
        long[] readLat = new long[1024];
        int nRead;
        long[] writeLat = new long[1024];
        int nWrite;

        void addLat(boolean read, long ns) {
            if (read) {
                if (nRead == readLat.length)
                    readLat = Arrays.copyOf(readLat, nRead * 2);
                readLat[nRead++] = ns;
            } else {
                if (nWrite == writeLat.length)
                    writeLat = Arrays.copyOf(writeLat, nWrite * 2);
                writeLat[nWrite++] = ns;
            }
        }
    }

    static String key(long i, int keySize) {
        String s = Long.toString(i);
        StringBuilder sb = new StringBuilder();
        for (int k = s.length(); k < keySize; k++)
            sb.append('0');
        return sb.append(s).toString();
    }

    public static void main(String[] argv) throws Exception {
        ExpArgs a = new ExpArgs(argv);
        Configuration conf = new Configuration(a.str("config"));
        final List<PID> replicas = conf.getProcesses();
        final long timeoutMs = a.num("timeout-ms", 2000);
        final double rateForPool = a.dbl("rate", 100);
        // Sessions = --pool N, else --clients (default 16; the harness sets it per cell). The Probe rule
        // max(64, ceil(2*R*T/1000)+16) is only logged here: with Load's 5 s timeout it would ask for
        // 1000+ sessions at R=100 and 10000+ at R=1000, and Load is closed-loop (concurrency = sessions).
        final int ruleSessions = Math.max(64, (int) Math.ceil(2 * rateForPool * timeoutMs / 1000.0) + 16);
        final int clients = a.has("pool") ? (int) a.num("pool", 16) : (int) a.num("clients", 16);
        System.err.println("Load: sessions=" + clients + " (rule max(64,ceil(2*R*T/1000)+16)=" + ruleSessions
                           + " for rate=" + rateForPool + " timeout-ms=" + timeoutMs + ")");
        final int keySize = (int) a.num("key-size", 16);
        final int valSize = (int) a.num("val-size", 256);

        if (a.has("preload")) {
            preload(replicas, clients, (int) a.num("preload", 0), keySize, valSize, timeoutMs);
            return;
        }

        final double rate = a.dbl("rate", 100);
        final long durationS = a.num("duration-s", 10);
        final int readPct = (int) a.num("read-pct", 0);
        final int keySpace = (int) a.num("key-space", 10000);
        final String out = a.str("out", null);

        final PacedLimiter limiter = new PacedLimiter(rate, System.nanoTime() + 50_000_000L);
        final long startNs = System.nanoTime();
        final long endNs = startNs + durationS * 1_000_000_000L;
        final WorkerStats[] stats = new WorkerStats[clients];
        final AtomicLong lastCompletionNs = new AtomicLong(startNs);
        Thread[] workers = new Thread[clients];
        for (int w = 0; w < clients; w++) {
            final int wi = w;
            stats[w] = new WorkerStats();
            workers[w] = new Thread(() -> {
                WorkerStats st = stats[wi];
                Random rnd = new Random(0xE7CD51E1L + wi);
                byte[] val = new byte[valSize];
                rnd.nextBytes(val);
                ExpClient c = new ExpClient(replicas, new ExpClient.Target(wi, replicas.size()));
                c.warmUp(timeoutMs);
                while (true) {
                    long slot = limiter.acquire();
                    if (slot >= endNs)
                        break;
                    boolean read = rnd.nextInt(100) < readPct;
                    byte[] k = key(rnd.nextInt(keySpace), keySize).getBytes(StandardCharsets.US_ASCII);
                    byte[] cmd = read ? KVService.encodeGet(k) : KVService.encodePut(k, val);
                    long t0 = System.nanoTime();
                    st.sent++;
                    ExpClient.Result r = c.call(cmd, t0 + timeoutMs * 1_000_000L);
                    long t1 = System.nanoTime();
                    switch (r.status) {
                        case SUCCESS:
                            st.success++;
                            st.addLat(read, t1 - t0);
                            break;
                        case TIMEOUT:
                            st.timeout++;
                            break;
                        default:
                            st.error++;
                            // brief pause so a dead replica does not turn the worker
                            // into a busy loop of refused connections
                            LockSupport.parkNanos(5_000_000L);
                    }
                    long prev;
                    while ((prev = lastCompletionNs.get()) < t1
                           && !lastCompletionNs.compareAndSet(prev, t1)) {
                    }
                }
                c.close();
            }, "load-worker-" + w);
            workers[w].setDaemon(true);
            workers[w].start();
        }
        for (Thread t : workers)
            t.join();

        long sent = 0, success = 0, timeout = 0, error = 0;
        List<long[]> reads = new ArrayList<long[]>(), writes = new ArrayList<long[]>();
        for (WorkerStats s : stats) {
            sent += s.sent;
            success += s.success;
            timeout += s.timeout;
            error += s.error;
            reads.add(Arrays.copyOf(s.readLat, s.nRead));
            writes.add(Arrays.copyOf(s.writeLat, s.nWrite));
        }
        long[] rl = merge(reads), wl = merge(writes);
        double elapsedS = Math.max(1e-9, (lastCompletionNs.get() - startNs) / 1e9);
        elapsedS = Math.max(elapsedS, durationS);
        String json = String.format(Locale.ROOT,
                "{\"throughput_ops_s\": %.3f, \"read_throughput_ops_s\": %.3f, "
                + "\"write_throughput_ops_s\": %.3f, \"read_avg_ms\": %.3f, \"write_avg_ms\": %.3f, "
                + "\"read_p99_ms\": %.3f, \"write_p99_ms\": %.3f, \"sent\": %d, \"success\": %d, "
                + "\"timeout\": %d, \"error\": %d}",
                success / elapsedS, rl.length / elapsedS, wl.length / elapsedS, avgMs(rl),
                avgMs(wl), p99Ms(rl), p99Ms(wl), sent, success, timeout, error);
        if (out != null) {
            try (Writer w = new OutputStreamWriter(new FileOutputStream(out),
                    StandardCharsets.UTF_8)) {
                w.write(json);
                w.write('\n');
            }
        }
        System.out.println(json);
    }

    private static long[] merge(List<long[]> parts) {
        int n = 0;
        for (long[] p : parts)
            n += p.length;
        long[] all = new long[n];
        int i = 0;
        for (long[] p : parts) {
            System.arraycopy(p, 0, all, i, p.length);
            i += p.length;
        }
        Arrays.sort(all);
        return all;
    }

    private static double avgMs(long[] ns) {
        if (ns.length == 0)
            return 0;
        double s = 0;
        for (long v : ns)
            s += v;
        return s / ns.length / 1e6;
    }

    /** Nearest-rank p99 of a sorted array, in ms. */
    private static double p99Ms(long[] sortedNs) {
        if (sortedNs.length == 0)
            return 0;
        int idx = (int) Math.ceil(0.99 * sortedNs.length) - 1;
        return sortedNs[Math.max(0, Math.min(idx, sortedNs.length - 1))] / 1e6;
    }

    private static void preload(final List<PID> replicas, int clients, final int count,
                                final int keySize, final int valSize, final long timeoutMs)
            throws InterruptedException, IOException {
        final AtomicInteger next = new AtomicInteger(0);
        final AtomicInteger failed = new AtomicInteger(0);
        Thread[] ts = new Thread[clients];
        for (int w = 0; w < clients; w++) {
            final int wi = w;
            ts[w] = new Thread(() -> {
                ExpClient c = new ExpClient(replicas, new ExpClient.Target(wi, replicas.size()));
                byte[] val = new byte[valSize];
                new Random(wi).nextBytes(val);
                int i;
                while ((i = next.getAndIncrement()) < count) {
                    byte[] cmd = KVService.encodePut(
                            key(i, keySize).getBytes(StandardCharsets.US_ASCII), val);
                    boolean ok = false;
                    for (int attempt = 0; attempt < 20 && !ok; attempt++) {
                        ok = c.call(cmd, System.nanoTime() + timeoutMs * 1_000_000L).status
                             == ExpClient.Status.SUCCESS;
                    }
                    if (!ok)
                        failed.incrementAndGet();
                }
                c.close();
            }, "preload-" + w);
            ts[w].start();
        }
        for (Thread t : ts)
            t.join();
        System.out.println("preloaded=" + (count - failed.get()) + " failed=" + failed.get());
        if (failed.get() > 0)
            System.exit(1);
    }
}
