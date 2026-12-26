package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.KafkaClients;
import com.chatflow.common.Topics;
import com.google.gson.Gson;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.UnifiedJedis;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The read side, over HTTP:
 *   GET /rooms/{id}/messages?limit=&page=         newest first
 *   GET /rooms/{id}/messages?since=&limit=&page=  oldest first: what a client missed since that time (epoch ms)
 *   GET /users/{id}/messages?limit=&page=         newest first, up to 24 months back
 *   GET /stats/top?by=rooms|users&limit=
 *   GET /health
 * "next" in a reply is the page value for the following page, absent on the last one.
 */
public final class Api implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(Api.class);
    private static final int MAX_LIMIT = 500;
    private static final long CATCH_UP_WAIT_MS = 5_000;
    /** Gateways' clocks differ a little and a message can take 12 s to save, so "since" starts this much earlier. */
    private static final long OVERLAP_MS = 30_000;

    private final Gson gson = new Gson();
    private final MessageStore store;
    private final UnifiedJedis redis;
    private final Admin kafka;
    private final String historyGroup;
    private final HttpServer http;
    private final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();

    /** @param historyGroup the consumer group that fills the store */
    public Api(int port, MessageStore store, UnifiedJedis redis, String bootstrapServers, String historyGroup) throws IOException {
        this.store = store;
        this.redis = redis;
        this.historyGroup = historyGroup;
        kafka = Admin.create(KafkaClients.config(bootstrapServers, Map.of(
                "default.api.timeout.ms", 5_000,
                "request.timeout.ms", 3_000)));
        http = HttpServer.create(new InetSocketAddress(port), 0);
        http.setExecutor(threads);
        http.createContext("/", this::handle);
        http.start();
    }

    int port() {
        return http.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        int status = 200;
        Object body;
        try {
            if (!exchange.getRequestMethod().equals("GET")) throw new BadRequest(405, "only GET is supported");
            body = answer(exchange.getRequestURI().getPath().split("/"), query(exchange.getRequestURI().getRawQuery()));
        } catch (BadRequest e) {
            status = e.status;
            body = Map.of("error", e.getMessage());
        } catch (Exception e) {
            LOG.warn("{} failed: {}", exchange.getRequestURI().getPath(), e.toString());
            status = 503;
            body = Map.of("error", "temporarily unavailable, please retry");
        }
        byte[] json = gson.toJson(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, json.length);
        try (var out = exchange.getResponseBody()) {
            out.write(json);
        }
    }

    private Object answer(String[] path, Map<String, String> query) throws Exception {
        String route = path.length == 4 ? path[1] + "/*/" + path[3] : String.join("/", path);
        return switch (route) {
            case "rooms/*/messages" -> room(number(path[2], "room", 1, Topics.ROOMS), query);
            case "users/*/messages" -> page(store.byUser((int) number(path[2], "user", 1, 100_000),
                    cursor(query, "o"), limit(query)), "o", limit(query));
            case "/stats/top" -> top(query);
            case "/health" -> health();
            default -> throw new BadRequest(404, "no such page");
        };
    }

    private Object room(long room, Map<String, String> query) throws Exception {
        int limit = limit(query);
        if (!query.containsKey("since")) {
            return page(store.byRoom((int) room, cursor(query, "o"), limit), "o", limit);
        }
        long since = number(query.get("since"), "since", 0, Long.MAX_VALUE / 2);
        MessageStore.Cursor from = cursor(query, "n");
        if (from == null) {
            waitUntilStored((int) room);
            from = new MessageStore.Cursor(Math.max(0, since - OVERLAP_MS), new UUID(0, 0));
        }
        return page(store.byRoomAfter((int) room, from, limit), "n", limit);
    }

    /**
     * Waits until every message Kafka holds for this room right now is in the store. Without this, a
     * message saved just before the client started listening could be in neither place it looks.
     */
    private void waitUntilStored(int room) throws Exception {
        TopicPartition partition = new TopicPartition(Topics.EVENTS, Topics.partition(room));
        long end = kafka.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                .get(5, TimeUnit.SECONDS).offset();
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CATCH_UP_WAIT_MS);
        while (true) {
            var stored = kafka.listConsumerGroupOffsets(historyGroup).partitionsToOffsetAndMetadata()
                    .get(5, TimeUnit.SECONDS).get(partition);
            if ((stored == null ? 0 : stored.offset()) >= end) return;
            if (System.nanoTime() > deadline) throw new TimeoutException("history is behind");
            Thread.sleep(50);
        }
    }

    private Object top(Map<String, String> query) {
        String by = query.getOrDefault("by", "rooms");
        String key = switch (by) {
            case "rooms" -> Counters.ROOMS;
            case "users" -> Counters.USERS;
            default -> throw new BadRequest(400, "by must be rooms or users");
        };
        return Map.of(by, redis.zrevrangeWithScores(key, 0, limit(query) - 1).stream()
                .map(t -> Map.of("id", Integer.parseInt(t.getElement()), "messages", (long) t.getScore())).toList());
    }

    private Object health() {
        store.ping();
        redis.ping();
        return Map.of("status", "healthy");
    }

    private static Map<String, Object> page(List<ChatEvent> messages, String direction, int limit) {
        Map<String, Object> page = new LinkedHashMap<>();
        page.put("messages", messages);
        if (messages.size() == limit) {
            ChatEvent last = messages.getLast();
            page.put("next", direction + "." + last.createdAt() + "." + last.messageId());
        }
        return page;
    }

    /** @param direction "o" towards older messages, "n" towards newer; a page of one is not valid for the other */
    private static MessageStore.Cursor cursor(Map<String, String> query, String direction) {
        String page = query.get("page");
        if (page == null) return null;
        String[] parts = page.split("\\.");
        try {
            if (parts.length != 3 || !parts[0].equals(direction)) throw new IllegalArgumentException();
            return new MessageStore.Cursor(number(parts[1], "page", 0, Long.MAX_VALUE / 2), UUID.fromString(parts[2]));
        } catch (IllegalArgumentException e) {
            throw new BadRequest(400, "page is not one this API returned");
        }
    }

    private static int limit(Map<String, String> query) {
        return (int) number(query.getOrDefault("limit", "50"), "limit", 1, MAX_LIMIT);
    }

    private static long number(String text, String name, long min, long max) {
        try {
            long value = Long.parseLong(text);
            if (value >= min && value <= max) return value;
        } catch (NumberFormatException e) {
            // same answer
        }
        throw new BadRequest(400, name + " must be a number from " + min + " to " + max);
    }

    private static Map<String, String> query(String raw) {
        Map<String, String> query = new HashMap<>();
        if (raw == null) return query;
        for (String pair : raw.split("&")) {
            String[] parts = pair.split("=", 2);
            query.put(parts[0], parts.length == 2 ? parts[1] : ""); // no valid value needs URL decoding
        }
        return query;
    }

    @Override
    public void close() {
        http.stop(1);
        threads.close();
        kafka.close();
    }

    private static final class BadRequest extends RuntimeException {
        private final int status;

        BadRequest(int status, String message) {
            super(message);
            this.status = status;
        }
    }
}
