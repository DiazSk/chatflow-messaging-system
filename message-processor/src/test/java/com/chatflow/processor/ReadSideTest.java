package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.chatflow.processor.Stack.ADMIN;
import static com.chatflow.processor.Stack.CREATED_AT;
import static com.chatflow.processor.Stack.KAFKA;
import static com.chatflow.processor.Stack.REDIS;
import static com.chatflow.processor.Stack.REDIS_SERVER;
import static com.chatflow.processor.Stack.STORE;
import static com.chatflow.processor.Stack.publish;
import static com.chatflow.processor.Stack.waitFor;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Counters, live fan-out and the read API. */
class ReadSideTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Test
    void countersSurviveReplaysAndALostRedis() throws Exception {
        publish(6, 700);
        String group = "counters";
        try (var running = counters(group)) {
            running.waitUntilCaughtUp();
            assertEquals(700, count(Counters.ROOMS, 6));
            assertEquals(70, count(Counters.USERS, 6_003));

            // Redis comes back empty while the consumer runs. No new message is needed to notice.
            REDIS.flushAll();
            waitFor("counts to be rebuilt", Duration.ofSeconds(30), () -> count(Counters.ROOMS, 6) == 700);
        }
        // Kafka is told to deliver everything again.
        var start = ADMIN.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().keySet().stream()
                .collect(Collectors.toMap(p -> p, p -> new OffsetAndMetadata(0)));
        ADMIN.alterConsumerGroupOffsets(group, start).all().get();
        try (var running = counters(group)) {
            publish(6, 30);
            waitFor("new messages to be counted", Duration.ofSeconds(30), () -> count(Counters.ROOMS, 6) >= 730);
            Thread.sleep(1_000);
        }
        assertEquals(730, count(Counters.ROOMS, 6));

        // Two consumers that both believe they own every partition, as after a long pause.
        REDIS.flushAll();
        try (var one = counters("zombie-1"); var two = counters("zombie-2")) {
            publish(6, 5_000);
            waitFor("both to finish", Duration.ofSeconds(60), () -> count(Counters.ROOMS, 6) >= 5_730);
            Thread.sleep(2_000);
        }
        assertEquals(5_730, count(Counters.ROOMS, 6));
        assertEquals(573, count(Counters.USERS, 6_003));
    }

    @Test
    void fanoutRepeatsRatherThanLosesWhenRedisStops() throws Exception {
        Set<String> heard = ConcurrentHashMap.newKeySet();
        try (Subscriber subscriber = new Subscriber("room:7", heard);
             var running = new Stack.Running("fanout-test", new EventConsumer(KAFKA.getBootstrapServers(), "fanout-test",
                     new Fanout(REDIS)::publish, record -> { }))) {
            Set<String> expected = publish(7, 300).stream().map(ChatEvent::toJson).collect(Collectors.toSet());
            waitFor("live messages", Duration.ofSeconds(30), () -> heard.containsAll(expected));

            String redis = REDIS_SERVER.getContainerId();
            REDIS_SERVER.getDockerClient().pauseContainerCmd(redis).exec();
            Set<String> during;
            try {
                during = publish(7, 300).stream().map(ChatEvent::toJson).collect(Collectors.toSet());
                Thread.sleep(3_000); // past the 2 s Redis timeout, so an attempt has failed
            } finally {
                REDIS_SERVER.getDockerClient().unpauseContainerCmd(redis).exec();
            }
            waitFor("messages sent during the outage", Duration.ofSeconds(30), () -> heard.containsAll(during));
        }
    }

    @Test
    void pagesHoldEveryMessageOnceInOrder() throws Exception {
        // Many share a millisecond, and they span three days and two months.
        List<ChatEvent> events = IntStream.range(0, 60).mapToObj(i -> new ChatEvent(UUID.randomUUID(), null, 8, 8_000, "alice",
                "#" + i, "TEXT", CREATED_AT, CREATED_AT - (i / 20) * 86_400_000L - (i % 20) / 7)).toList();
        STORE.save(events);
        STORE.save(events);
        try (Api api = api("unused")) {
            List<String> newestFirst = pages(api, "/rooms/8/messages?limit=7");
            assertEquals(60, newestFirst.size());
            assertEquals(ids(events), Set.copyOf(newestFirst));
            assertEquals(newestFirst, pages(api, "/users/8000/messages?limit=7"));
            assertEquals(newestFirst, pages(api, "/rooms/8/messages?limit=60")); // last page is exactly full

            Map<String, Long> createdAt = events.stream().collect(Collectors.toMap(e -> e.messageId().toString(), ChatEvent::createdAt));
            assertEquals(newestFirst.stream().sorted(Comparator.comparing(createdAt::get).reversed()).toList(), newestFirst);

            List<String> oldestFirst = pages(api, "/rooms/8/messages?since=0&limit=7");
            assertEquals(newestFirst.reversed(), oldestFirst);
            // From one day before the newest: the overlap of 30 s must not reach the day before that.
            assertEquals(40, pages(api, "/rooms/8/messages?limit=7&since=" + (CREATED_AT - 86_400_000L)).size());
        }
    }

    @Test
    void catchingUpWaitsForMessagesStillOnTheirWay() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (Api api = api("slow"); var running = Stack.history("slow", batch -> {
            try {
                release.await();
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
            STORE.save(batch);
        })) {
            List<ChatEvent> events = publish(9, 40);
            String path = "/rooms/9/messages?limit=500&since=" + CREATED_AT;
            assertEquals(503, get(api, path).statusCode(), "answered without the messages still in Kafka");

            var answer = HTTP.sendAsync(request(api, path), HttpResponse.BodyHandlers.ofString());
            Thread.sleep(500);
            assertFalse(answer.isDone());
            release.countDown();
            assertEquals(ids(events), Set.copyOf(messageIds(JsonParser.parseString(answer.get().body()).getAsJsonObject())));
        }
    }

    @Test
    void badRequestsGetAnExplanationNotAnError() throws Exception {
        try (Api api = api("unused")) {
            assertEquals(200, get(api, "/health").statusCode());
            assertEquals(200, get(api, "/stats/top?by=users&limit=3").statusCode());
            assertEquals("{\"messages\":[]}", get(api, "/users/99999/messages").body());
            for (String path : List.of("/rooms/0/messages", "/rooms/21/messages", "/rooms/x/messages", "/users/-1/messages",
                    "/rooms/1/messages?limit=0", "/rooms/1/messages?limit=501", "/rooms/1/messages?page=zzz",
                    "/rooms/1/messages?page=n.1." + UUID.randomUUID(), "/rooms/1/messages?since=yesterday",
                    "/rooms/1/messages?since=9223372036854775807", "/stats/top?by=planets")) {
                HttpResponse<String> reply = get(api, path);
                assertEquals(400, reply.statusCode(), path);
                assertTrue(JsonParser.parseString(reply.body()).getAsJsonObject().has("error"), path);
            }
            for (String path : List.of("/", "/rooms", "/rooms/1", "/nope/1/messages")) assertEquals(404, get(api, path).statusCode(), path);
            var post = HttpRequest.newBuilder(uri(api, "/health")).POST(HttpRequest.BodyPublishers.ofString("x")).build();
            assertEquals(405, HTTP.send(post, HttpResponse.BodyHandlers.ofString()).statusCode());
        }
    }

    private static Stack.Running counters(String group) {
        return new Stack.Running(group, new Counters(KAFKA.getBootstrapServers(), group, REDIS));
    }

    private static long count(String key, int member) {
        Double score = REDIS.zscore(key, String.valueOf(member));
        return score == null ? 0 : score.longValue();
    }

    private static Api api(String historyGroup) throws Exception {
        return new Api(0, STORE, REDIS, KAFKA.getBootstrapServers(), historyGroup);
    }

    private static URI uri(Api api, String path) {
        return URI.create("http://localhost:" + api.port() + path);
    }

    private static HttpRequest request(Api api, String path) {
        return HttpRequest.newBuilder(uri(api, path)).build();
    }

    private static HttpResponse<String> get(Api api, String path) throws Exception {
        return HTTP.send(request(api, path), HttpResponse.BodyHandlers.ofString());
    }

    /** Follows "next" to the end. */
    private static List<String> pages(Api api, String path) throws Exception {
        List<String> ids = new ArrayList<>();
        String next = "";
        while (true) {
            HttpResponse<String> reply = get(api, path + next);
            assertEquals(200, reply.statusCode(), reply.body());
            JsonObject page = JsonParser.parseString(reply.body()).getAsJsonObject();
            ids.addAll(messageIds(page));
            if (!page.has("next")) return ids;
            next = "&page=" + page.get("next").getAsString();
        }
    }

    private static List<String> messageIds(JsonObject page) {
        return page.getAsJsonArray("messages").asList().stream().map(m -> m.getAsJsonObject().get("messageId").getAsString()).toList();
    }

    private static Set<String> ids(List<ChatEvent> events) {
        return events.stream().map(e -> e.messageId().toString()).collect(Collectors.toSet());
    }

    private static final class Subscriber implements AutoCloseable {
        private final Jedis jedis = new Jedis(new HostAndPort(REDIS_SERVER.getHost(), REDIS_SERVER.getMappedPort(6379)),
                DefaultJedisClientConfig.builder().build());

        Subscriber(String channel, Set<String> heard) throws Exception {
            CountDownLatch ready = new CountDownLatch(1);
            Thread.ofVirtual().start(() -> jedis.subscribe(new JedisPubSub() {
                @Override public void onSubscribe(String c, int n) { ready.countDown(); }
                @Override public void onMessage(String c, String message) { heard.add(message); }
            }, channel));
            ready.await();
        }

        @Override public void close() { jedis.close(); }
    }
}
