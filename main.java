import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.channels.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

public class AegisBroker {
    private final int port;
    private final Selector selector;
    private final Map<String, Deque<byte[]>> topics = new ConcurrentHashMap<>();
    private final ExecutorService workerPool = Executors.newFixedThreadPool(8);
    private final AtomicBoolean isRunning = new AtomicBoolean(true);

    public AegisBroker(int port) throws IOException {
        this.port = port;
        this.selector = Selector.open();
        ServerSocketChannel serverChannel = ServerSocketChannel.open();
        serverChannel.bind(new InetSocketAddress(port));
        serverChannel.configureBlocking(false);
        serverChannel.register(selector, SelectionKey.OP_ACCEPT);
    }

    public void start() {
        System.out.println("[!] Aegis Broker initialized on port: " + port);
        while (isRunning.get()) {
            try {
                selector.select();
                Set<SelectionKey> keys = selector.selectedKeys();
                Iterator<SelectionKey> iter = keys.iterator();

                while (iter.hasNext()) {
                    SelectionKey key = iter.next();
                    iter.remove();

                    if (key.isAcceptable()) {
                        handleAccept(key);
                    } else if (key.isReadable()) {
                        handleRead(key);
                    }
                }
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    private void handleAccept(SelectionKey key) throws IOException {
        ServerSocketChannel server = (ServerSocketChannel) key.channel();
        SocketChannel client = server.accept();
        client.configureBlocking(false);
        client.register(selector, SelectionKey.OP_READ);
        System.out.println("[+] Node connected: " + client.getRemoteAddress());
    }

    private void handleRead(SelectionKey key) {
        SocketChannel client = (SocketChannel) key.channel();
        ByteBuffer buffer = ByteBuffer.allocate(1024);
        
        try {
            int bytesRead = client.read(buffer);
            if (bytesRead == -1) {
                client.close();
                return;
            }

            workerPool.submit(() -> {
                buffer.flip();
                processPayload(client, buffer);
            });

        } catch (IOException e) {
            key.cancel();
        }
    }

    private synchronized void processPayload(SocketChannel client, ByteBuffer buffer) {
        byte command = buffer.get();
        int topicLen = buffer.getInt();
        byte[] topicBytes = new byte[topicLen];
        buffer.get(topicBytes);
        String topic = new String(topicBytes);

        if (command == 0x01) { // PUBLISH
            int dataLen = buffer.getInt();
            byte[] data = new byte[dataLen];
            buffer.get(data);
            topics.computeIfAbsent(topic, k -> new ConcurrentLinkedDeque<>()).add(data);
            System.out.println("[PUSH] Topic: " + topic + " | Size: " + dataLen + "b");
        } else if (command == 0x02) { // SUBSCRIBE
            sendLatest(client, topic);
        }
    }

    private void sendLatest(SocketChannel client, String topic) {
        Deque<byte[]> queue = topics.get(topic);
        if (queue != null && !queue.isEmpty()) {
            byte[] data = queue.poll();
            try {
                ByteBuffer response = ByteBuffer.allocate(data.length + 4);
                response.putInt(data.length);
                response.put(data);
                response.flip();
                client.write(response);
            } catch (IOException e) {
                e.printStackTrace();
            }
        }
    }

    public static void main(String[] args) throws IOException {
        new AegisBroker(9090).start();
    }
}
