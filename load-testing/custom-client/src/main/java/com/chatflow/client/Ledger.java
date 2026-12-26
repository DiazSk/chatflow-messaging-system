package com.chatflow.client;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.io.PrintWriter;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * Sends uniquely numbered messages at a fixed rate and records which ones the gateway acknowledged.
 * Comparing that list with the database shows whether "success" meant the message was kept.
 *
 * The rate does not slow down when the server does, and latency counts from when a message was
 * due, so a stalled server shows up as latency instead of being hidden.
 *
 * The ID is the first word of the message text, so any server version can be tested unmodified.
 *
 * Usage: java -cp client.jar com.chatflow.client.Ledger &lt;ws-base-uri&gt; &lt;msgs-per-sec&gt; &lt;seconds&gt; &lt;out-dir&gt;
 * Writes acked.txt (one ID per line) and client.json. LEDGER_SUFFIX appends text to every message.
 */
public class Ledger {

    private static final int ROOMS = 20;
    private static final long ACK_GRACE_MS = 15_000;
    private static final long RECONNECT_MS = 500;

    private final String baseUri;
    private final String runId = Long.toString(System.currentTimeMillis(), 36);
    private final AtomicLongArray latencyNanos; // 0 = no success reply
    private final long[] dueNanos;
    private final AtomicInteger acked = new AtomicInteger();
    private final AtomicInteger rejected = new AtomicInteger();

    private Ledger(String baseUri, int total) {
        this.baseUri = baseUri;
        this.latencyNanos = new AtomicLongArray(total);
        this.dueNanos = new long[total];
    }

    public static void main(String[] args) throws Exception {
        int rate = Integer.parseInt(args[1]);
        int seconds = Integer.parseInt(args[2]);
        new Ledger(args[0], rate * seconds).run(rate, Path.of(args[3]));
        System.exit(0); // WebSocket threads are not daemons
    }

    private void run(int rate, Path outDir) throws Exception {
        int total = dueNanos.length;
        String suffix = System.getenv().getOrDefault("LEDGER_SUFFIX", "");
        WebSocketClient[] rooms = new WebSocketClient[ROOMS];
        long[] lastConnectMs = new long[ROOMS];
        for (int r = 0; r < ROOMS; r++) {
            rooms[r] = client(r);
            if (!rooms[r].connectBlocking()) throw new IllegalStateException("cannot connect to " + baseUri);
        }

        int notSent = 0;
        long start = System.nanoTime();
        for (int i = 0; i < total; i++) {
            long due = start + (long) (i * 1e9 / rate);
            dueNanos[i] = due;
            for (long wait; (wait = due - System.nanoTime()) > 0; ) LockSupport.parkNanos(wait);

            int r = i % ROOMS;
            if (!rooms[r].isOpen()) {
                notSent++;
                long now = System.currentTimeMillis();
                if (now - lastConnectMs[r] > RECONNECT_MS) {
                    lastConnectMs[r] = now;
                    rooms[r] = client(r);
                    rooms[r].connect(); // async: later messages use it once it is open
                }
                continue;
            }
            JsonObject m = new JsonObject();
            int user = i % 100_000 + 1;
            m.addProperty("userId", String.valueOf(user));
            m.addProperty("username", "user" + user);
            m.addProperty("message", runId + "-" + i + suffix);
            m.addProperty("timestamp", Instant.now().toString());
            m.addProperty("messageType", "TEXT");
            try {
                rooms[r].send(m.toString());
            } catch (RuntimeException closedMeanwhile) {
                notSent++;
            }
        }
        double sendSeconds = (System.nanoTime() - start) / 1e9;

        long deadline = System.currentTimeMillis() + ACK_GRACE_MS;
        while (acked.get() + rejected.get() + notSent < total && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        for (WebSocketClient c : rooms) c.close();
        report(outDir, rate, sendSeconds, notSent);
    }

    private WebSocketClient client(int room) {
        WebSocketClient c = new WebSocketClient(URI.create(baseUri + "room" + (room + 1))) {
            @Override public void onMessage(String text) { onReply(text); }
            @Override public void onOpen(ServerHandshake h) { }
            @Override public void onClose(int code, String reason, boolean remote) { }
            @Override public void onError(Exception e) { }
        };
        c.setTcpNoDelay(true);
        return c;
    }

    private void onReply(String text) {
        long now = System.nanoTime();
        JsonObject reply = JsonParser.parseString(text).getAsJsonObject();
        if (!reply.has("status")) return; // a broadcast, not a reply
        if (!"success".equals(reply.get("status").getAsString())) {
            rejected.incrementAndGet();
            return;
        }
        String id = reply.getAsJsonObject("originalMessage").get("message").getAsString().split(" ", 2)[0];
        if (!id.startsWith(runId + "-")) return;
        int i = Integer.parseInt(id.substring(runId.length() + 1));
        if (latencyNanos.compareAndSet(i, 0, Math.max(1, now - dueNanos[i]))) acked.incrementAndGet();
    }

    private void report(Path outDir, int rate, double sendSeconds, int notSent) throws Exception {
        Files.createDirectories(outDir);
        long[] latencies = new long[latencyNanos.length()];
        int n = 0;
        try (PrintWriter out = new PrintWriter(outDir.resolve("acked.txt").toFile())) {
            for (int i = 0; i < latencies.length; i++) {
                long l = latencyNanos.get(i);
                if (l == 0) continue;
                latencies[n++] = l;
                out.println(runId + "-" + i);
            }
        }
        Arrays.sort(latencies, 0, n);
        JsonObject json = new JsonObject();
        json.addProperty("targetRate", rate);
        json.addProperty("offered", latencies.length);
        json.addProperty("sendSeconds", Math.round(sendSeconds * 10) / 10.0);
        json.addProperty("acked", n);
        json.addProperty("rejected", rejected.get());
        json.addProperty("notSent", notSent);
        json.addProperty("noReply", latencies.length - n - rejected.get() - notSent);
        for (int p : new int[]{50, 95, 99}) {
            json.addProperty("ackP" + p + "Ms", n == 0 ? null : latencies[(int) (n * (p / 100.0))] / 10_000 / 100.0);
        }
        Files.writeString(outDir.resolve("client.json"), json + "\n");
        System.out.println(json);
    }
}
