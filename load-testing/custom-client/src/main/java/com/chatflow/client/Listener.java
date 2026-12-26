package com.chatflow.client;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;

/**
 * Follows one room the way a chat client should: takes live messages, reconnects when cut off, and
 * whenever the gateway says "resync", fetches what it missed from the read API.
 */
final class Listener {

    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();

    private final URI gateway;
    private final String history;
    private final BiConsumer<String, Boolean> onArrival; // message text, and whether it came live
    private final ExecutorService catchUps = Executors.newSingleThreadExecutor(); // one at a time

    // Everything up to `complete` has arrived. Live messages move it only while nothing before them can be
    // missing; otherwise a message received just after a reconnect would hide the gap in front of it.
    private long complete = System.currentTimeMillis();
    private long newest;
    private boolean synced;
    private int interruptions; // only a catch-up that began after the latest one can make this synced again

    Listener(String gatewayBase, String api, int room, BiConsumer<String, Boolean> onArrival) {
        this.gateway = URI.create(gatewayBase + "room" + room);
        this.history = api + "/rooms/" + room + "/messages?limit=500&since=";
        this.onArrival = onArrival;
    }

    void connect() {
        new WebSocketClient(gateway) {
            @Override public void onMessage(String text) {
                JsonObject frame = JsonParser.parseString(text).getAsJsonObject();
                if (!frame.has("type")) return;
                if (frame.get("type").getAsString().equals("resync")) {
                    int interruption = interrupted();
                    catchUps.submit(() -> catchUp(interruption));
                } else {
                    arrived(frame.getAsJsonObject("event"), true);
                }
            }
            @Override public void onOpen(ServerHandshake h) { }
            @Override public void onError(Exception e) { }
            @Override public void onClose(int code, String reason, boolean remote) {
                interrupted(); // the gateway sends a resync after the next connect
                pause();
                Listener.this.connect();
            }
        }.connect();
    }

    private synchronized int interrupted() {
        synced = false;
        return ++interruptions;
    }

    private synchronized void arrived(JsonObject event, boolean live) {
        onArrival.accept(event.get("message").getAsString(), live);
        newest = Math.max(newest, event.get("createdAt").getAsLong());
        if (synced) complete = Math.max(complete, newest);
    }

    /** Retries until it has everything: the API refuses while history is still behind. */
    private void catchUp(int interruption) {
        long since;
        synchronized (this) {
            since = complete;
        }
        String page = "";
        while (true) {
            try {
                HttpResponse<String> reply = HTTP.send(HttpRequest.newBuilder(URI.create(history + since + page))
                        .timeout(Duration.ofSeconds(15)).build(), HttpResponse.BodyHandlers.ofString());
                if (reply.statusCode() == 200) {
                    JsonObject body = JsonParser.parseString(reply.body()).getAsJsonObject();
                    JsonArray messages = body.getAsJsonArray("messages");
                    for (JsonElement m : messages) arrived(m.getAsJsonObject(), false);
                    if (!body.has("next")) break;
                    page = "&page=" + body.get("next").getAsString();
                    continue;
                }
            } catch (Exception e) {
                // the API is down; try again
            }
            pause();
        }
        synchronized (this) {
            if (interruption != interruptions) return;
            synced = true;
            complete = Math.max(complete, newest);
        }
    }

    private static void pause() {
        try {
            Thread.sleep(Ledger.RECONNECT_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
