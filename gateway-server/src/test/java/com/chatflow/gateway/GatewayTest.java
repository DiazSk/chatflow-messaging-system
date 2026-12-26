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
import org.testcontainers.kafka.KafkaContainer;

import java.net.ServerSocket;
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

/** Drives the real gateway over a WebSocket against a real Kafka. */
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class GatewayTest {

    private static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka-native:4.3.2")
            .withCreateContainerCmdModifier(c -> c.getHostConfig().withMemory(512L << 20));

    private static EventPublisher publisher;
    private static ChatServer server;
    private static int port;

    @BeforeAll
    static void start() throws Exception {
        KAFKA.start();
        Topics.ensure(KAFKA.getBootstrapServers(), (short) 1);
        publisher = new EventPublisher(KAFKA.getBootstrapServers());
        try (ServerSocket free = new ServerSocket(0)) {
            port = free.getLocalPort();
        }
        server = new ChatServer(port, publisher);
        server.start();
    }

    @AfterAll
    static void stop() throws Exception {
        server.stop(1_000);
        publisher.close();
        KAFKA.stop();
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

        Client(String room) throws Exception {
            super(URI.create("ws://localhost:" + port + "/chat/" + room));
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

        @Override public void onMessage(String text) { replies.add(JsonParser.parseString(text).getAsJsonObject()); }
        @Override public void onOpen(ServerHandshake handshake) { }
        @Override public void onClose(int code, String reason, boolean remote) { }
        @Override public void onError(Exception e) { }
    }
}
