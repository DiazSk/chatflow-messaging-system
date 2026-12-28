package com.chatflow.gateway;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import org.java_websocket.WebSocket;
import org.java_websocket.WebSocketImpl;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Validates client messages and publishes them. A client is told "success" only after Kafka has
 * saved its message.
 *
 * Clients also receive, without asking:
 *   {"type":"message","event":{...}}  a message in their room, from any gateway, possibly more than once
 *   {"type":"resync"}                 messages may have been missed: fetch them from the read API
 */
public class ChatServer extends WebSocketServer {

    private final Gson gson = new Gson();
    private final EventPublisher publisher;
    private final LiveMessages live;
    private final Map<Integer, Set<WebSocket>> rooms = new ConcurrentHashMap<>();

    private static final String RESYNC = "{\"type\":\"resync\"}";
    /** Unsent messages one slow client may hold in memory before it is disconnected to catch up later. */
    private static final int MAX_UNSENT = 10_000;

    // Metrics
    private final AtomicLong totalReceived = new AtomicLong(0);
    private final AtomicLong totalPublished = new AtomicLong(0);
    private final AtomicLong totalErrors = new AtomicLong(0);

    public ChatServer(int port, EventPublisher publisher, String redisHost, int redisPort) {
        super(new InetSocketAddress(port));
        // After a crash, connections from the old process keep the port busy for up to a minute.
        setReuseAddr(true);
        setTcpNoDelay(true); // otherwise small replies wait for the client to confirm the previous one
        this.publisher = publisher;
        this.live = new LiveMessages(redisHost, redisPort, this::deliver, () -> broadcast(RESYNC));
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        String resourceDescriptor = conn.getResourceDescriptor(); // e.g. /chat/room5
        String roomId = extractRoomId(resourceDescriptor);
        if (!isValidRoomId(roomId)) {
            conn.close(1008, "Invalid roomId. Use /chat/room{1-20}");
            System.out.println("Rejected connection: " + conn.getRemoteSocketAddress()
                    + " | invalid room path: " + resourceDescriptor);
            return;
        }
        // Store validated roomId as attachment for easy access in onMessage
        conn.setAttachment(roomId);
        Set<WebSocket> room = rooms.computeIfAbsent(Integer.parseInt(roomId), k -> ConcurrentHashMap.newKeySet());
        room.add(conn);
        if (!conn.isOpen()) room.remove(conn); // closed meanwhile, so onClose may already have run
        // After joining, so that nothing falls between what the client fetches and what it is sent.
        // If this gateway is not listening yet, everyone gets this once it is.
        if (live.isListening()) send(conn, RESYNC);
        System.out.println("New connection: " + conn.getRemoteSocketAddress() + " | room: " + roomId);
    }

    @Override
    public void onMessage(WebSocket conn, String text) {
        totalReceived.incrementAndGet();

        ChatMessage message;
        try {
            message = gson.fromJson(text, ChatMessage.class);
        } catch (JsonParseException e) {
            reject(conn, null, "message is not valid JSON");
            return;
        }
        String problem = message == null ? "message is empty" : validateMessage(message);
        if (problem != null) {
            reject(conn, message, problem);
            return;
        }

        String room = conn.getAttachment();
        if (room == null) return; // onOpen refused this room and is closing the connection
        int roomId = Integer.parseInt(room);
        ChatEvent event = new ChatEvent(UUID.randomUUID(), message.getClientMessageId(), roomId,
                Integer.parseInt(message.getUserId()), message.getUsername(), message.getMessage(),
                message.getMessageType(), Instant.parse(message.getTimestamp()).toEpochMilli(),
                System.currentTimeMillis());

        publisher.publish(event).whenComplete((ok, error) -> {
            if (error != null) {
                reject(conn, message, "Message was not confirmed as saved, please retry");
                return;
            }
            totalPublished.incrementAndGet();
            reply(conn, new ServerResponse(message, event.messageId().toString(),
                    Instant.ofEpochMilli(event.createdAt()).toString(), "success", null));
        });
    }

    private void deliver(int roomId, String event) {
        Set<WebSocket> room = rooms.getOrDefault(roomId, Set.of());
        for (WebSocket conn : room) {
            if (((WebSocketImpl) conn).outQueue.size() > MAX_UNSENT) {
                room.remove(conn);
                conn.closeConnection(1013, "too slow, reconnect and catch up");
            }
        }
        broadcast("{\"type\":\"message\",\"event\":" + event + "}", room);
    }

    private void reject(WebSocket conn, ChatMessage message, String reason) {
        totalErrors.incrementAndGet();
        reply(conn, new ServerResponse(message, null, Instant.now().toString(), "error", reason));
    }

    private void reply(WebSocket conn, ServerResponse response) {
        send(conn, gson.toJson(response));
    }

    private void send(WebSocket conn, String text) {
        try {
            conn.send(text);
        } catch (WebsocketNotConnectedException clientLeft) {
            // Nobody to tell. The message is saved or not regardless.
        }
    }

    /**
     * Extract room ID from the WebSocket resource descriptor.
     * Expected format: /chat/room{id} or /chat/{id}
     */
    private String extractRoomId(String resourceDescriptor) {
        if (resourceDescriptor == null) return "unknown";
        
        if (resourceDescriptor.startsWith("/chat/room")) {
            return resourceDescriptor.substring("/chat/room".length());
        } else if (resourceDescriptor.startsWith("/chat/")) {
            return resourceDescriptor.substring("/chat/".length());
        }
        return "unknown";
    }

    private boolean isValidRoomId(String roomId) {
        if (roomId == null || roomId.isEmpty()) return false;
        try {
            int parsed = Integer.parseInt(roomId);
            return parsed >= 1 && parsed <= Topics.ROOMS;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private String validateMessage(ChatMessage msg) {
        // Validate userId
        if (msg.getUserId() == null || msg.getUserId().isEmpty()) {
            return "userID is required";
        }
        try {
            int userId = Integer.parseInt(msg.getUserId());
            if (userId < 1 || userId > 100000) {
                return "userID must be between 1 and 100000";
            }
        } catch (NumberFormatException e) {
            return "userID must be a valid number";
        }

        // Validate username
        if (msg.getUsername() == null || msg.getUsername().isEmpty()) {
            return "username is required";
        }
        if (!msg.getUsername().matches("^[a-zA-Z0-9]+$")) {
            return "username must be alphanumeric (only letters and numbers)";
        }
        int usernameLength = msg.getUsername().length();
        if (usernameLength < 3 || usernameLength > 20) {
            return "username must be between 3 and 20 characters";
        }

        // Validate message
        if (msg.getMessage() == null || msg.getMessage().isEmpty()) {
            return "message is required";
        }
        if (msg.getMessage().length() > 500) {
            return "message must be 1-500 characters";
        }

        // Validate messageType
        if (msg.getMessageType() == null) {
            return "messageType is required";
        }
        String type = msg.getMessageType();
        if (!type.equals("TEXT") && !type.equals("JOIN") && !type.equals("LEAVE")) {
            return "messageType must be TEXT, JOIN, or LEAVE";
        }

        // Validate timestamp
        if (msg.getTimestamp() == null || msg.getTimestamp().isEmpty()) {
            return "timestamp is required";
        }
        try {
            Instant.parse(msg.getTimestamp()).toEpochMilli(); // also fails for years too far out to store
        } catch (Exception e) {
            return "timestamp must be a valid ISO 8601 format";
        }

        String clientMessageId = msg.getClientMessageId();
        if (clientMessageId != null && (clientMessageId.isEmpty() || clientMessageId.length() > 64)) {
            return "clientMessageId must be 1-64 characters";
        }

        return null;
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        String roomId = conn.getAttachment();
        Set<WebSocket> room = roomId == null ? null : rooms.get(Integer.parseInt(roomId));
        if (room != null) room.remove(conn);
        System.out.println("Connection closed: " + conn.getRemoteSocketAddress());
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        System.err.println("WebSocket error: " + ex.getMessage());
        // No connection means the server itself failed, for example because its port is taken. The health
        // check would keep answering, so clients would still be sent here: exit and be restarted instead.
        if (conn == null) Runtime.getRuntime().halt(1);
    }

    @Override
    public void onStart() {
        System.out.println("ChatServer started on port: " + getPort());
        Thread.ofPlatform().daemon().name("live-messages").start(live);
    }

    @Override
    public void stop(int timeout, String closeMessage) throws InterruptedException {
        live.close();
        super.stop(timeout, closeMessage);
    }

    /** False while Redis is unreachable. Messages are still accepted then. */
    public boolean isDeliveringLive() { return live.isListening(); }

    // Metrics getters for health endpoint
    public long getTotalReceived() { return totalReceived.get(); }
    public long getTotalPublished() { return totalPublished.get(); }
    public long getTotalErrors() { return totalErrors.get(); }
}
