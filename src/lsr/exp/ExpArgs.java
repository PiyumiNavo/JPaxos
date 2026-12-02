package lsr.exp;

import java.util.HashMap;
import java.util.Map;

/** Tiny "--key value" argument parser for the experiment tools. */
final class ExpArgs {
    private final Map<String, String> map = new HashMap<String, String>();

    ExpArgs(String[] argv) {
        for (int i = 0; i < argv.length; i++) {
            String a = argv[i];
            if (!a.startsWith("--"))
                throw new IllegalArgumentException("Unexpected argument: " + a);
            if (i + 1 >= argv.length)
                throw new IllegalArgumentException("Missing value for " + a);
            map.put(a.substring(2), argv[++i]);
        }
    }

    boolean has(String k) {
        return map.containsKey(k);
    }

    String str(String k) {
        String v = map.get(k);
        if (v == null)
            throw new IllegalArgumentException("Missing required argument --" + k);
        return v;
    }

    String str(String k, String def) {
        String v = map.get(k);
        return v == null ? def : v;
    }

    long num(String k, long def) {
        String v = map.get(k);
        return v == null ? def : Long.parseLong(v);
    }

    double dbl(String k, double def) {
        String v = map.get(k);
        return v == null ? def : Double.parseDouble(v);
    }
}
