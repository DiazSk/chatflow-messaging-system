package com.chatflow.gateway;

public class ServerResponse {
    private ChatMessage originalMessage;
    private String messageId; // null unless saved
    private String serverTimestamp;
    private String status;
    private String errorMessage;

    public ServerResponse(ChatMessage originalMessage, String messageId, String serverTimestamp, String status, String errorMessage) {
        this.originalMessage = originalMessage;
        this.messageId = messageId;
        this.serverTimestamp = serverTimestamp;
        this.status = status;
        this.errorMessage = errorMessage;
    }

    public ChatMessage getOriginalMessage() { return originalMessage; }
    public String getMessageId() { return messageId; }
    public String getServerTimestamp() { return serverTimestamp; }
    public String getStatus() { return status; }
    public String getErrorMessage() { return errorMessage; }
}
