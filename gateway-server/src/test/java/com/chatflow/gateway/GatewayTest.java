package com.chatflow.gateway;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import com.google.gson.Gson;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import redis.clients.jedis.RedisClient;

import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Drives the real gateway over a WebSocket against a real Kafka and Redis. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class GatewayTest {

    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.3.2")
            .withStartupAttempts(3) // this image has crashed while starting
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(512L << 20));

    private static final GenericContainer<?> REDIS = new GenericContainer<>("redis:7.4-alpine").withExposedPorts(6379);

    private static EventPublisher publisher;
    private static ChatServer server;
    private static int port;

    @BeforeAll
    static void start() throws Exception {
        Startables.deepStart(KAFKA, REDIS).join();
        Topics.ensure(KAFKA.getBootstrapServers(), (short) 1);
        publisher = new EventPublisher(KAFKA.getBootstrapServers());
        port = freePort();
        server = new ChatServer(port, publisher, REDIS.getHost(), REDIS.getMappedPort(6379));
        server.start();
    }

    private static int freePort() throws Exception {
        try (ServerSocket free = new ServerSocket(0)) {
            return free.getLocalPort();
        }
    }

    @AfterAll
    static void stop() throws Exception {
        server.stop(1_000);
        publisher.close();
        KAFKA.stop();
        REDIS.stop();
    }

    @Test
    void aMessageReachesItsRoomOnEveryGatewayAndNoOtherRoom() throws Exception {
        int otherPort = freePort();
        ChatServer other = new ChatServer(otherPort, publisher, REDIS.getHost(), REDIS.getMappedPort(6379));
        other.start();
        try (Client here = new Client("room11"); Client there = new Client(otherPort, "room11"); Client elsewhere = new Client(otherPort, "room12");
             RedisClient redis = RedisClient.create(REDIS.getHost(), REDIS.getMappedPort(6379))) {
            for (Client c : List.of(here, there, elsewhere)) assertEquals("resync", c.nextLive().get("type").getAsString());
            String event = new ChatEvent(java.util.UUID.randomUUID(), null, 11, 1, "alice", "said \"hi\" 👋🏽", "TEXT", 1, 1).toJson();
            assertEquals(2, redis.publish("room:11", event), "gateways listening");
            for (Client c : List.of(here, there)) {
                JsonObject live = c.nextLive();
                assertEquals("message", live.get("type").getAsString());
                assertEquals(JsonParser.parseString(event), live.get("event"));
            }
            assertNull(elsewhere.live.poll(500, TimeUnit.MILLISECONDS), "message reached another room");
        } finally {
            other.stop(1_000);
        }
    }

    /** On Linux, the side that closes a connection first keeps its port busy for a minute, as a crash also does. */
    @Test
    void aGatewayCanStartAgainRightAwayOnTheSamePort() throws Exception {
        int samePort = freePort();
        for (int start = 1; start <= 2; start++) {
            ChatServer gateway = new ChatServer(samePort, publisher, REDIS.getHost(), REDIS.getMappedPort(6379));
            gateway.start();
            try (Client ready = new Client(samePort, "room14"); Socket silent = new Socket("localhost", samePort)) {
                assertEquals("resync", ready.nextLive().get("type").getAsString());
                silent.getOutputStream().write(("GET /chat/room14 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                        + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").getBytes());
                assertEquals('H', silent.getInputStream().read()); // connected, and it never answers the goodbye
                gateway.stop(1_000);
            }
        }
    }

    /** A paused Redis goes silent without closing the connection, which is the hard case to notice. */
    @Test
    void messagesAreAcceptedWhileRedisIsAwayAndClientsAreToldToCatchUp() throws Exception {
        try (Client client = new Client("room13")) {
            assertEquals("resync", client.nextLive().get("type").getAsString());
            String redis = REDIS.getContainerId();
            REDIS.getDockerClient().pauseContainerCmd(redis).exec();
            try {
                long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
                while (server.isDeliveringLive()) {
                    assertTrue(System.nanoTime() < deadline, "the gateway did not notice that Redis is gone");
                    Thread.sleep(100);
                }
                assertEquals("success", client.ask(message("no redis", null)).get("status").getAsString());
                assertNull(client.live.poll(), "told to catch up too early");
            } finally {
                REDIS.getDockerClient().unpauseContainerCmd(redis).exec();
            }
            assertEquals("resync", client.nextLive().get("type").getAsString());
        }
    }

    @Test
    void aClientThatStopsReadingIsDisconnectedAndOthersAreNotHeldUp() throws Exception {
        try (Client client = new Client("room14"); Socket stuck = new Socket()) {
            stuck.setReceiveBufferSize(4_096);
            stuck.connect(new java.net.InetSocketAddress("localhost", port));
            stuck.getOutputStream().write(("GET /chat/room14 HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
                    + "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n").getBytes());
            InputStream in = stuck.getInputStream();
            assertEquals('H', in.read()); // joined, and never reads again
            assertEquals("resync", client.nextLive().get("type").getAsString());

            String event = new ChatEvent(java.util.UUID.randomUUID(), null, 14, 1, "alice", "x".repeat(500), "TEXT", 1, 1).toJson();
            int sent = 0;
            try (RedisClient redis = RedisClient.create(REDIS.getHost(), REDIS.getMappedPort(6379))) {
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                while (server.getConnections().size() > 1) {
                    assertTrue(System.nanoTime() < deadline, "the stuck client is still connected");
                    try (var pipeline = redis.pipelined()) {
                        for (int i = 0; i < 1_000; i++) pipeline.publish("room:14", event);
                    }
                    sent += 1_000;
                    // Keep pace with the healthy client, so that only the stuck one falls behind.
                    for (int i = 0; i < 1_000; i++) assertEquals("message", client.nextLive().get("type").getAsString());
                }
            }
            assertTrue(sent >= 10_000, "disconnected after only " + sent);
        }
    }

    @Test
    void quotesAndEmojiReachKafkaUnchanged() throws Exception {
        String text = "she said \"hi\" \\ to me 👋🏽 نص\n\"timestamp\":\"fake\"";
        try (Client client = new Client("room7")) {
            JsonObject reply = client.ask(message(text, "retry-1"));
            assertEquals("success", reply.get("status").getAsString());

            ChatEvent event = findInKafka(reply.get("messageId").getAsString());
            assertEquals(text, event.message());
            assertEquals("retry-1", event.clientMessageId());
            assertEquals(7, event.roomId());
            assertEquals(Instants.SENT_AT, event.sentAt());
        }
    }

    @Test
    void invalidMessagesAreRejectedAndTheConnectionStaysUsable() throws Exception {
        try (Client client = new Client("room1")) {
            for (String bad : List.of("not json", "", "null", message("", null), message("x".repeat(501), null),
                    message("ok", "i".repeat(65)),
                    message("ok", null).replace(Instants.SENT, "+1000000000-12-31T23:59:59Z"))) {
                assertEquals("error", client.ask(bad).get("status").getAsString(), bad);
            }
            assertEquals("success", client.ask(message("ok", null)).get("status").getAsString());
        }
    }

    @Test
    void neverSaysSuccessWhileKafkaIsDown() throws Exception {
        try (Client client = new Client("room2")) {
            String kafka = KAFKA.getContainerId();
            KAFKA.getDockerClient().pauseContainerCmd(kafka).exec();
            try {
                client.send(message("lost?", null));
                assertNull(client.replies.poll(3, TimeUnit.SECONDS), "replied before Kafka saved anything");
                JsonObject reply = client.next();
                assertEquals("error", reply.get("status").getAsString());
            } finally {
                KAFKA.getDockerClient().unpauseContainerCmd(kafka).exec();
            }
            assertEquals("success", client.ask(message("back", null)).get("status").getAsString());
        }
    }

    @Test
    void everyMessageSentDuringAnOutageIsAnswered() throws Exception {
        try (Client client = new Client("room3")) {
            String kafka = KAFKA.getContainerId();
            KAFKA.getDockerClient().pauseContainerCmd(kafka).exec();
            try {
                // Spread out, because Kafka's own timeout did not fire for messages sent this way.
                for (int i = 0; i < 6; i++) {
                    client.send(message("during " + i, null));
                    Thread.sleep(1_000);
                }
                for (int i = 0; i < 6; i++) {
                    JsonObject reply = client.replies.poll(13, TimeUnit.SECONDS);
                    assertNotNull(reply, "only " + i + " of 6 messages were answered");
                    assertEquals("error", reply.get("status").getAsString());
                }
            } finally {
                KAFKA.getDockerClient().unpauseContainerCmd(kafka).exec();
            }
        }
    }

    /** Last, because Kafka does not come back. Unlike a paused broker, a stopped one refuses connections. */
    @Test
    @Order(Integer.MAX_VALUE)
    void aBurstIsAnsweredWhenKafkaIsGone() throws Exception {
        try (Client client = new Client("room4")) {
            assertEquals("success", client.ask(message("before", null)).get("status").getAsString());
            KAFKA.stop();
            Thread.sleep(2_000); // long enough for Kafka's client to notice and drop what it knew about the topic
            for (int i = 0; i < 400; i++) client.send(message("burst " + i, null));
            long deadline = System.nanoTime() + Duration.ofSeconds(16).toNanos();
            for (int i = 0; i < 400; i++) {
                JsonObject reply = client.replies.poll(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                assertNotNull(reply, "only " + i + " of 400 messages were answered");
                assertEquals("error", reply.get("status").getAsString());
            }
        }
    }

    private static final class Instants {
        static final String SENT = "2026-01-02T03:04:05.678Z";
        static final long SENT_AT = java.time.Instant.parse(SENT).toEpochMilli();
    }

    private static String message(String text, String clientMessageId) {
        JsonObject m = new JsonObject();
        m.addProperty("userId", "42");
        m.addProperty("username", "alice");
        m.addProperty("message", text);
        m.addProperty("timestamp", Instants.SENT);
        m.addProperty("messageType", "TEXT");
        if (clientMessageId != null) m.addProperty("clientMessageId", clientMessageId);
        return new Gson().toJson(m);
    }

    private static ChatEvent findInKafka(String messageId) {
        Map<String, Object> config = Map.of("bootstrap.servers", KAFKA.getBootstrapServers());
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            var partitions = consumer.partitionsFor(Topics.EVENTS).stream()
                    .map(p -> new org.apache.kafka.common.TopicPartition(p.topic(), p.partition())).toList();
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            List<ChatEvent> seen = new ArrayList<>();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    ChatEvent event = ChatEvent.fromJson(record.value());
                    if (event.messageId().toString().equals(messageId)) {
                        assertEquals(String.valueOf(event.roomId()), record.key());
                        return event;
                    }
                    seen.add(event);
                }
            }
            throw new AssertionError(messageId + " is not in Kafka; found " + seen);
        }
    }

    private static final class Client extends WebSocketClient implements AutoCloseable {
        final BlockingQueue<JsonObject> replies = new LinkedBlockingQueue<>();
        final BlockingQueue<JsonObject> live = new LinkedBlockingQueue<>();

        Client(String room) throws Exception {
            this(port, room);
        }

        Client(int gatewayPort, String room) throws Exception {
            super(URI.create("ws://localhost:" + gatewayPort + "/chat/" + room));
            assertTrue(connectBlocking(5, TimeUnit.SECONDS));
        }

        JsonObject ask(String text) throws InterruptedException {
            send(text);
            return next();
        }

        JsonObject next() throws InterruptedException {
            JsonObject reply = replies.poll(20, TimeUnit.SECONDS);
            assertNotNull(reply, "no reply");
            return reply;
        }

        JsonObject nextLive() throws InterruptedException {
            JsonObject message = live.poll(20, TimeUnit.SECONDS);
            assertNotNull(message, "nothing arrived");
            return message;
        }

        @Override public void onMessage(String text) {
            JsonObject message = JsonParser.parseString(text).getAsJsonObject();
            (message.has("status") ? replies : live).add(message);
        }
        @Override public void onOpen(ServerHandshake handshake) { }
        @Override public void onClose(int code, String reason, boolean remote) { }
        @Override public void onError(Exception e) { }
    }
}
