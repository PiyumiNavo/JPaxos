package lsr.exp;

import static lsr.common.ProcessDescriptor.processDescriptor;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Experiment marker log. Emits single-line, machine-parsable events on logger
 * <code>lsr.exp</code> at INFO level:
 * 
 * <pre>
 * EXP ts_ms=&lt;epoch ms&gt; node=&lt;localId&gt; ev=&lt;NAME&gt; k1=v1 k2=v2 ...
 * </pre>
 * 
 * Call sites must guard with {@link #enabled()} so that no argument boxing or
 * formatting happens when the logger is disabled.
 */
public final class ExpLog {
    private static final Logger logger = LoggerFactory.getLogger("lsr.exp");

    private static volatile int nodeOverride = Integer.MIN_VALUE;

    private ExpLog() {}

    /** True if events would be written. Cheap; use as a guard at call sites. */
    public static boolean enabled() {
        return logger.isInfoEnabled();
    }

    /**
     * Sets the node id used in the lines before the ProcessDescriptor exists
     * (and overrides it afterwards). Called by ReplicaMain.
     */
    public static void setNodeId(int id) {
        nodeOverride = id;
    }

    static int nodeId() {
        if (nodeOverride != Integer.MIN_VALUE)
            return nodeOverride;
        return processDescriptor == null ? -1 : processDescriptor.localId;
    }

    /**
     * Logs one event.
     * 
     * @param name event name, e.g. "SUSPECT"
     * @param kv alternating keys and values: k1, v1, k2, v2, ...
     */
    public static void event(String name, Object... kv) {
        if (!logger.isInfoEnabled())
            return;
        logger.info(format(System.currentTimeMillis(), nodeId(), name, kv));
    }

    /** Builds the line text (without trailing newline). */
    public static String format(long tsMs, int node, String name, Object... kv) {
        if (kv.length % 2 != 0)
            throw new IllegalArgumentException("kv must be key/value pairs");
        StringBuilder sb = new StringBuilder(96);
        sb.append("EXP ts_ms=").append(tsMs);
        sb.append(" node=").append(node);
        sb.append(" ev=").append(name);
        for (int i = 0; i < kv.length; i += 2) {
            sb.append(' ').append(kv[i]).append('=');
            String v = String.valueOf(kv[i + 1]);
            for (int j = 0; j < v.length(); j++) {
                char c = v.charAt(j);
                sb.append(Character.isWhitespace(c) ? '_' : c);
            }
        }
        return sb.toString();
    }
}
