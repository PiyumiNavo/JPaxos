package lsr.paxos.network;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketTimeoutException;

import org.junit.Test;

import lsr.paxos.messages.Message;
import lsr.paxos.messages.MessageFactory;
import lsr.paxos.messages.Propose;

/**
 * Regression test: after a partial write to a peer (socket buffers full, write
 * interest enabled and later cleared), subsequent messages to that peer must be
 * written immediately, without waiting for the peer to send any data.
 * 
 * The peer here is a raw socket that never sends anything to the network under
 * test.
 */
public class TcpInterreplicaNioWriteStallTest extends TcpInterreplicaNioNetworkCommon {

    private static final int BIG = 64 * 1024 * 1024;

    @Test(timeout = 30000)
    public void messageAfterPartialWriteIsNotStalled() throws Exception {
        TcpInterreplicaNioNetwork network = new TcpInterreplicaNioNetwork();
        network.start();

        ServerSocket server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(pid1.getReplicaPort()));
        try {
            Socket socket = server.accept();
            socket.setReceiveBufferSize(64 * 1024);
            DataInputStream in = new DataInputStream(socket.getInputStream());
            assertEquals(0, in.readInt());

            // Let the connection settle, then send a message that cannot fit
            // in socket buffers, while the peer does not read -> partial write
            Thread.sleep(500);
            Message big = new Propose(1, 2, new byte[BIG]);
            network.send(big, 1);
            Thread.sleep(1000);

            // peer drains the big message (and sends nothing back)
            int size = in.readInt();
            assertEquals(big.byteSize(), size);
            byte[] sink = new byte[64 * 1024];
            int remaining = size;
            while (remaining > 0) {
                int r = in.read(sink, 0, Math.min(sink.length, remaining));
                assertTrue("EOF while draining", r > 0);
                remaining -= r;
            }

            // let network finish the write and clear write interest
            Thread.sleep(300);

            Message small = new Propose(3, 4, new byte[] {'x'});
            socket.setSoTimeout(500);
            long start = System.nanoTime();
            network.send(small, 1);
            try {
                assertEquals(small.byteSize(), in.readInt());
                Message received = MessageFactory.create(in);
                assertArrayEquals(small.toByteArray(), received.toByteArray());
            } catch (SocketTimeoutException e) {
                throw new AssertionError("Small message stalled for >500 ms after partial write", e);
            }
            long ms = (System.nanoTime() - start) / 1000000;
            assertTrue("Small message took " + ms + " ms", ms < 500);
            socket.close();
        } finally {
            try {
                server.close();
            } catch (IOException e) {
            }
        }
    }
}
