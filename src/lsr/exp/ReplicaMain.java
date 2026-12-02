package lsr.exp;

import java.util.concurrent.CountDownLatch;

import lsr.common.Configuration;
import lsr.paxos.replica.Replica;

/**
 * Entry point for experiment replicas:
 * <code>java lsr.exp.ReplicaMain &lt;localId&gt; &lt;path/to/paxos.properties&gt;</code>.
 * Runs a {@link Replica} with a {@link KVService} and blocks forever (does not
 * read stdin).
 */
public final class ReplicaMain {
    private ReplicaMain() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: lsr.exp.ReplicaMain <localId> <paxos.properties>");
            System.exit(2);
        }
        final int localId = Integer.parseInt(args[0]);
        ExpLog.setNodeId(localId);

        Runtime.getRuntime().addShutdownHook(new Thread("ExpShutdownHook") {
            @Override
            public void run() {
                if (ExpLog.enabled())
                    ExpLog.event("SHUTDOWN_SIGNAL");
            }
        });

        Configuration conf = new Configuration(args[1]);
        Replica replica = new Replica(conf, localId, new KVService());
        if (ExpLog.enabled())
            ExpLog.event("START", "n", conf.getN());
        replica.start();
        ExpStats.start(replica);

        new CountDownLatch(1).await();
    }
}
