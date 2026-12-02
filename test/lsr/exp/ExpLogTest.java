package lsr.exp;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

public class ExpLogTest {
    private Logger expLogger;
    private ListAppender<ILoggingEvent> appender;
    private Level oldLevel;

    @Before
    public void setUp() {
        expLogger = (Logger) LoggerFactory.getLogger("lsr.exp");
        oldLevel = expLogger.getLevel();
        appender = new ListAppender<ILoggingEvent>();
        appender.start();
        expLogger.addAppender(appender);
        ExpLog.setNodeId(2);
    }

    @After
    public void tearDown() {
        expLogger.detachAppender(appender);
        expLogger.setLevel(oldLevel);
        ExpLog.setNodeId(Integer.MIN_VALUE);
    }

    @Test
    public void formatsExactLine() {
        assertEquals("EXP ts_ms=1234 node=1 ev=VIEW_PREPARED view=3 firstUncommitted=10 nextId=12",
                ExpLog.format(1234L, 1, "VIEW_PREPARED", "view", 3, "firstUncommitted", 10,
                        "nextId", 12));
    }

    @Test
    public void formatsEventWithoutFields() {
        assertEquals("EXP ts_ms=5 node=0 ev=START", ExpLog.format(5L, 0, "START"));
    }

    @Test
    public void replacesWhitespaceInValues() {
        assertEquals("EXP ts_ms=5 node=0 ev=X k=a_b_c",
                ExpLog.format(5L, 0, "X", "k", "a b\tc"));
    }

    @Test(expected = IllegalArgumentException.class)
    public void rejectsOddKvLength() {
        ExpLog.format(5L, 0, "X", "k");
    }

    @Test
    public void eventLogsOneInfoLineOnExpLogger() {
        expLogger.setLevel(Level.INFO);
        long before = System.currentTimeMillis();
        ExpLog.event("SUSPECT", "view", 4, "leader", 1);
        long after = System.currentTimeMillis();

        assertEquals(1, appender.list.size());
        ILoggingEvent e = appender.list.get(0);
        assertEquals(Level.INFO, e.getLevel());
        assertEquals("lsr.exp", e.getLoggerName());
        String msg = e.getFormattedMessage();
        String[] parts = msg.split(" ");
        assertEquals("EXP", parts[0]);
        assertTrue(parts[1].startsWith("ts_ms="));
        long ts = Long.parseLong(parts[1].substring("ts_ms=".length()));
        assertTrue(ts >= before && ts <= after);
        assertEquals("node=2", parts[2]);
        assertEquals("ev=SUSPECT", parts[3]);
        assertEquals("view=4", parts[4]);
        assertEquals("leader=1", parts[5]);
        assertEquals(6, parts.length);
    }

    @Test
    public void disabledLoggerEmitsNothing() {
        expLogger.setLevel(Level.WARN);
        assertFalse(ExpLog.enabled());
        ExpLog.event("SUSPECT", "view", 4);
        assertEquals(0, appender.list.size());
    }
}
