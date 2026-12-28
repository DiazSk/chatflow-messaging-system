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
import java.util.stream.IntStream;

/**
 * Sends uniquely numbered messages at a fixed rate and records which ones the gateway acknowledged.
 * Comparing that list with the database shows whether "success" meant the message was kept.
 *
 * The rate does not slow down when the server does, and latency counts from when a message was
 * due, so a stalled server shows up as latency instead of being hidden.
 *
 * The ID is the first word of the message text, so any server version can be tested unmodified.
 *
 * Given a second gateway and the read API, it also listens there the way a real client would, and
 * checks that every acknowledged message arrives, live or by catching up.
 *
 * Usage: java -jar client.jar &lt;ws-base-uri&gt; &lt;msgs-per-sec&gt; &lt;seconds&gt; &lt;out-dir&gt; [&lt;listen-ws-base-uri&gt; &lt;api-uri&gt;]
 * Writes acked.txt (one ID per line) and client.json. LEDGER_SUFFIX appends text to every message.
 */
public class Ledger {

    private static final int ROOMS = 20;
    private static final long ACK_GRACE_MS = 15_000;
    static final long RECONNECT_MS = 500;
    /** Long enough for a consumer that was down for 75 s to come back and clear its backlog. */
    private static final long DELIVERY_GRACE_MS = 150_000;

    private final String baseUri;
    private final String runId = Long.toString(System.currentTimeMillis(), 36);
    private final AtomicLongArray latencyNanos; // 0 = no success reply
    private final long[] dueNanos;
    private final AtomicInteger acked = new AtomicInteger();
    private final AtomicInteger rejected = new AtomicInteger();
    private final AtomicLongArray arrivalNanos; // on the listening side; 0 = never arrived
    private final AtomicInteger caughtUp = new AtomicInteger();
    private long startedAtMs;

    private Ledger(String baseUri, int total) {
        this.baseUri = baseUri;
        this.latencyNanos = new AtomicLongArray(total);
        this.dueNanos = new long[total];
        this.arrivalNanos = new AtomicLongArray(total);
    }

    public static void main(String[] args) throws Exception {
        Thread.currentThread().setUncaughtExceptionHandler((thread, e) -> {
            e.printStackTrace();
            Runtime.getRuntime().halt(1); // the listeners' threads would keep a failed run waiting forever
        });
        int rate = Integer.parseInt(args[1]);
        int seconds = Integer.parseInt(args[2]);
        Ledger ledger = new Ledger(args[0], rate * seconds);
        boolean listen = args.length > 4;
        if (listen) {
            for (int room = 1; room <= ROOMS; room++) new Listener(args[4], args[5], room, ledger::onArrival).connect();
        }
        ledger.run(rate, Path.of(args[3]), listen);
        System.exit(0); // WebSocket threads are not daemons
    }

    private void run(int rate, Path outDir, boolean listen) throws Exception {
        int total = dueNanos.length;
        String suffix = System.getenv().getOrDefault("LEDGER_SUFFIX", "");
        WebSocketClient[] rooms = new WebSocketClient[ROOMS];
        long[] lastConnectMs = new long[ROOMS];
        for (int r = 0; r < ROOMS; r++) {
            rooms[r] = client(r);
            if (!rooms[r].connectBlocking()) throw new IllegalStateException("cannot connect to " + baseUri);
        }

        int notSent = 0;
        startedAtMs = System.currentTimeMillis();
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
        deadline = System.currentTimeMillis() + DELIVERY_GRACE_MS;
        while (listen && notDelivered() > 0 && System.currentTimeMillis() < deadline) Thread.sleep(100);
        report(outDir, rate, sendSeconds, notSent, listen);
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
        int i = index(reply.getAsJsonObject("originalMessage").get("message").getAsString());
        if (i >= 0 && latencyNanos.compareAndSet(i, 0, Math.max(1, now - dueNanos[i]))) acked.incrementAndGet();
    }

    /** Which message of this run a text belongs to, or -1. */
    private int index(String text) {
        String id = text.split(" ", 2)[0];
        return id.startsWith(runId + "-") ? Integer.parseInt(id.substring(runId.length() + 1)) : -1;
    }

    private void onArrival(String text, boolean live) {
        int i = index(text);
        if (i < 0 || !arrivalNanos.compareAndSet(i, 0, Math.max(1, System.nanoTime() - dueNanos[i]))) return;
        if (!live) caughtUp.incrementAndGet();
    }

    private long notDelivered() {
        return IntStream.range(0, dueNanos.length).filter(i -> latencyNanos.get(i) != 0 && arrivalNanos.get(i) == 0).count();
    }

    private static void percentiles(JsonObject json, String name, long[] sorted, int n) {
        for (int p : new int[]{50, 95, 99}) {
            json.addProperty(name + "P" + p + "Ms", n == 0 ? null : sorted[(int) (n * (p / 100.0))] / 10_000 / 100.0);
        }
    }

    private void report(Path outDir, int rate, double sendSeconds, int notSent, boolean listen) throws Exception {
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
        json.addProperty("startedAtMs", startedAtMs);
        json.addProperty("targetRate", rate);
        json.addProperty("offered", latencies.length);
        json.addProperty("sendSeconds", Math.round(sendSeconds * 10) / 10.0);
        json.addProperty("acked", n);
        json.addProperty("rejected", rejected.get());
        json.addProperty("notSent", notSent);
        json.addProperty("noReply", latencies.length - n - rejected.get() - notSent);
        percentiles(json, "ack", latencies, n);
        json.addProperty("ackMaxMs", n == 0 ? null : latencies[n - 1] / 10_000 / 100.0);
        if (listen) {
            json.addProperty("caughtUp", caughtUp.get());
            json.addProperty("notDelivered", notDelivered());
            long[] arrivals = IntStream.range(0, dueNanos.length).mapToLong(arrivalNanos::get).filter(l -> l != 0).sorted().toArray();
            percentiles(json, "delivery", arrivals, arrivals.length);
        }
        Files.writeString(outDir.resolve("client.json"), json + "\n");
        System.out.println(json);
    }
}
