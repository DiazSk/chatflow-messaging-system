package com.chatflow.processor;

import com.chatflow.common.ChatEvent;
import com.chatflow.common.Topics;
import redis.clients.jedis.Response;
import redis.clients.jedis.UnifiedJedis;

import java.util.ArrayList;
import java.util.List;

/**
 * Sends saved messages to every gateway through Redis Pub/Sub. Redis keeps nothing, so a gateway that
 * is not listening misses them; it then tells its clients to fetch what they missed from history.
 */
final class Fanout {

    private final UnifiedJedis redis;

    Fanout(UnifiedJedis redis) {
        this.redis = redis;
    }

    /** Returns once Redis has taken every event. If it throws, publish them again: clients ignore repeats. */
    void publish(List<ChatEvent> events) {
        List<Response<Long>> replies = new ArrayList<>(events.size());
        try (var pipeline = redis.pipelined()) {
            for (ChatEvent e : events) replies.add(pipeline.publish(Topics.LIVE_CHANNEL + e.roomId(), e.toJson()));
        }
        // Throws if Redis refused one, for example while it is still loading its data after a restart.
        replies.forEach(Response::get);
    }
}
