package lsr.paxos;

import static lsr.common.ProcessDescriptor.processDescriptor;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.invocation.InvocationOnMock;
import org.mockito.stubbing.Answer;

import lsr.common.ClientRequest;
import lsr.common.NewSingleThreadDispatcher;
import lsr.common.ProcessDescriptorHelper;
import lsr.common.RequestId;
import lsr.paxos.core.Paxos;
import lsr.paxos.core.ProposerImpl;
import lsr.paxos.replica.ClientRequestBatcher;
import lsr.paxos.replica.DecideCallback;
import lsr.paxos.replica.Replica;

/**
 * Regression test: a batch request pending when the batcher is suspended
 * (leader deposed less than MaxBatchDelay after requestBatch) must not leave
 * stale batchRequested state that prevents the timer from being armed after
 * the batcher is resumed (lost wakeup).
 */
public class NewPassiveBatcherSuspendTest {
    private NewSingleThreadDispatcher paxosDispatcher;
    private ProposerImpl proposer;
    private NewPassiveBatcher batcher;
    private CountDownLatch notified;

    @Before
    public void setUp() {
        ProcessDescriptorHelper.initialize(3, 0);

        paxosDispatcher = new NewSingleThreadDispatcher("TestPaxosDispatcher");
        paxosDispatcher.start();

        proposer = mock(ProposerImpl.class);
        notified = new CountDownLatch(1);
        doAnswer(new Answer<Object>() {
            @Override
            public Object answer(InvocationOnMock invocation) {
                notified.countDown();
                return null;
            }
        }).when(proposer).notifyAboutNewBatch();

        Paxos paxos = mock(Paxos.class);
        when(paxos.getProposer()).thenReturn(proposer);
        when(paxos.getDispatcher()).thenReturn(paxosDispatcher);

        batcher = new NewPassiveBatcher(paxos, mock(Replica.class));
        batcher.setDecideCallback(mock(DecideCallback.class));
    }

    @After
    public void tearDown() {
        paxosDispatcher.executeAndWait(new Runnable() {
            @Override
            public void run() {
                batcher.suspendBatcher();
            }
        });
    }

    @Test
    public void shouldNotifyAboutBatchAfterSuspendResumeWithPendingBatchRequest()
            throws Exception {
        paxosDispatcher.executeAndWait(() -> batcher.resumeBatcher(0));

        // Arms the MaxBatchDelay timer; nothing to batch yet.
        batcher.requestBatch();
        // Deposed well before MaxBatchDelay expires.
        paxosDispatcher.executeAndWait(() -> batcher.suspendBatcher());
        // Re-elected.
        paxosDispatcher.executeAndWait(() -> batcher.resumeBatcher(0));

        batcher.enqueueClientRequest(
                new ClientRequest(new RequestId(1, 1), new byte[] {1, 2, 3}),
                mock(ClientRequestBatcher.class));
        batcher.requestBatch();

        long waitMs = 5 * processDescriptor.maxBatchDelay + 500;
        assertTrue("proposer.notifyAboutNewBatch() not called within " + waitMs + " ms",
                notified.await(waitMs, TimeUnit.MILLISECONDS));
    }
}
