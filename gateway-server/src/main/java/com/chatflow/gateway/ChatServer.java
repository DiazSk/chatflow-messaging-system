package com.chatflow.gateway;

import com.chatflow.common.ChatEvent;
import org.java_websocket.WebSocket;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;
import com.google.gson.Gson;
import com.google.gson.JsonParseException;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Validates client messages and publishes them. A client is told "success" only after Kafka has
 * saved its message.
 */
public class ChatServer extends WebSocketServer {

    private final Gson gson = new Gson();
    private final EventPublisher publisher;

    // Metrics
    private final AtomicLong totalReceived = new AtomicLong(0);
    private final AtomicLong totalPublished = new AtomicLong(0);
    private final AtomicLong totalErrors = new AtomicLong(0);

    public ChatServer(int port, EventPublisher publisher) {
        super(new InetSocketAddress(port));
        this.publisher = publisher;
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

    private void reject(WebSocket conn, ChatMessage message, String reason) {
        totalErrors.incrementAndGet();
        reply(conn, new ServerResponse(message, null, Instant.now().toString(), "error", reason));
    }

    private void reply(WebSocket conn, ServerResponse response) {
        try {
            conn.send(gson.toJson(response));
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
            return parsed >= 1 && parsed <= 20;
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
        System.out.println("Connection closed: " + conn.getRemoteSocketAddress());
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        System.err.println("WebSocket error: " + ex.getMessage());
    }

    @Override
    public void onStart() {
        System.out.println("ChatServer started on port: " + getPort());
    }

    // Metrics getters for health endpoint
    public long getTotalReceived() { return totalReceived.get(); }
    public long getTotalPublished() { return totalPublished.get(); }
    public long getTotalErrors() { return totalErrors.get(); }
}
