package lsr.exp;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;

import lsr.paxos.messages.Message;
import lsr.paxos.messages.MessageType;
import lsr.paxos.network.MessageHandler;
import lsr.paxos.network.Network;
import lsr.paxos.replica.Replica;
import lsr.paxos.storage.Storage;

/**
 * Daemon thread that logs an <code>ev=STATS</code> line every 1000 ms with
 * protocol state and per-interval counters (all counters are deltas since the
 * previous STATS line; message types with a zero count are omitted):
 * view, leader, firstUncommitted, nextId, executeUB, sent_&lt;Type&gt;,
 * sentB_&lt;Type&gt;, rcv_&lt;Type&gt;, fsync_n, fsync_sum_us, fsync_max_us, dt_ms.
 */
public final class ExpStats implements Runnable {
    private static final int NTYPES = MessageType.values().length;
    private static final AtomicLongArray sentCount = new AtomicLongArray(NTYPES);
    private static final AtomicLongArray sentBytes = new AtomicLongArray(NTYPES);
    private static final AtomicLongArray rcvCount = new AtomicLongArray(NTYPES);
    private static final AtomicLong fsyncN = new AtomicLong();
    private static final AtomicLong fsyncSumUs = new AtomicLong();
    private static final AtomicLong fsyncMaxUs = new AtomicLong();
    private static volatile boolean active = false;

    private final Replica replica;

    private ExpStats(Replica replica) {
        this.replica = replica;
    }

    /**
     * Starts the stats thread and hooks the network counters. Does nothing
     * (no thread, no hooks) if logger <code>lsr.exp</code> is not at INFO.
     */
    public static synchronized void start(Replica replica) {
        if (active || !ExpLog.enabled())
            return;
        MessageHandler counter = new MessageHandler() {
            @Override
            public void onMessageReceived(Message msg, int sender) {
                rcvCount.incrementAndGet(msg.getType().ordinal());
            }

            @Override
            public void onMessageSent(Message message, BitSet destinations) {
                int t = message.getType().ordinal();
                int n = destinations.cardinality();
                sentCount.addAndGet(t, n);
                sentBytes.addAndGet(t, (long) message.byteSize() * n);
            }
        };
        Network.addMessageListener(MessageType.ANY, counter);
        Network.addMessageListener(MessageType.SENT, counter);
        active = true;
        Thread t = new Thread(new ExpStats(replica), "ExpStats");
        t.setDaemon(true);
        t.start();
    }

    /** Returns a start token for an fsync timing, or 0 if stats are off. */
    public static long fsyncBegin() {
        return active ? System.nanoTime() : 0L;
    }

    /** Records an fsync that started at the token returned by fsyncBegin. */
    public static void fsyncEnd(long token) {
        if (token == 0L)
            return;
        long us = (System.nanoTime() - token) / 1000;
        fsyncN.incrementAndGet();
        fsyncSumUs.addAndGet(us);
        fsyncMaxUs.accumulateAndGet(us, Math::max);
    }

    @Override
    public void run() {
        long next = System.currentTimeMillis() + 1000;
        long last = System.currentTimeMillis();
        while (true) {
            long now = System.currentTimeMillis();
            if (now < next) {
                try {
                    Thread.sleep(next - now);
                } catch (InterruptedException e) {
                    return;
                }
            }
            now = System.currentTimeMillis();
            next += 1000;
            if (next < now)
                next = now + 1000;
            try {
                report(now - last);
            } catch (RuntimeException e) {
                // never let stats kill the process
            }
            last = now;
        }
    }

    private void report(long dtMs) {
        Storage st = replica.getPaxos() == null ? null : replica.getPaxos().getStorage();
        List<Object> kv = new ArrayList<Object>();
        kv.add("view");
        kv.add(st == null ? -1 : st.getView());
        kv.add("leader");
        kv.add(st == null ? -1 : replica.getLeader());
        kv.add("firstUncommitted");
        kv.add(st == null ? -1 : st.getFirstUncommitted());
        kv.add("nextId");
        kv.add(st == null ? -1 : st.getLog().getNextId());
        kv.add("executeUB");
        kv.add(replica.getReplicaStorage().getExecuteUB());
        for (MessageType mt : MessageType.values()) {
            if (mt == MessageType.ANY || mt == MessageType.SENT)
                continue;
            int i = mt.ordinal();
            long c = sentCount.getAndSet(i, 0);
            long b = sentBytes.getAndSet(i, 0);
            long r = rcvCount.getAndSet(i, 0);
            if (c != 0) {
                kv.add("sent_" + mt.name());
                kv.add(c);
                kv.add("sentB_" + mt.name());
                kv.add(b);
            }
            if (r != 0) {
                kv.add("rcv_" + mt.name());
                kv.add(r);
            }
        }
        kv.add("fsync_n");
        kv.add(fsyncN.getAndSet(0));
        kv.add("fsync_sum_us");
        kv.add(fsyncSumUs.getAndSet(0));
        kv.add("fsync_max_us");
        kv.add(fsyncMaxUs.getAndSet(0));
        kv.add("dt_ms");
        kv.add(dtMs);
        ExpLog.event("STATS", kv.toArray());
    }
}
