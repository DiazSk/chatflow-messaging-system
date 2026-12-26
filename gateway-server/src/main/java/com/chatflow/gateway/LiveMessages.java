package com.chatflow.gateway;

import com.chatflow.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.exceptions.JedisException;

import java.util.function.BiConsumer;

/**
 * Listens on Redis for messages accepted by any gateway. Redis keeps nothing for a listener that is
 * away, so every time listening starts (again), clients must be told to fetch what they missed.
 * The gateway keeps accepting messages while Redis is down.
 */
public final class LiveMessages implements Runnable, AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(LiveMessages.class);
    private static final long PING_MS = 3_000;
    private static final int SILENCE_LIMIT_MS = 10_000; // no message and no ping reply: the connection is dead
    private static final long RETRY_MS = 1_000;

    private final HostAndPort redis;
    private final BiConsumer<Integer, String> onMessage;
    private final Runnable onListening;
    private volatile boolean listening;
    private volatile boolean closed;
    private volatile Jedis connection;

    /**
     * @param onMessage   takes a room and the event as JSON
     * @param onListening runs whenever listening has started; {@link #isListening()} is true by then
     */
    public LiveMessages(String redisHost, int redisPort, BiConsumer<Integer, String> onMessage, Runnable onListening) {
        this.redis = new HostAndPort(redisHost, redisPort);
        this.onMessage = onMessage;
        this.onListening = onListening;
    }

    public boolean isListening() {
        return listening;
    }

    /** Runs until {@link #close()}. */
    @Override
    public void run() {
        while (!closed) {
            try (Jedis jedis = new Jedis(redis, DefaultJedisClientConfig.builder()
                    .timeoutMillis(3_000).blockingSocketTimeoutMillis(SILENCE_LIMIT_MS).build())) {
                connection = jedis;
                if (closed) return;
                Listener listener = new Listener();
                Thread pings = Thread.ofVirtual().start(listener::keepPinging);
                try {
                    jedis.psubscribe(listener, Topics.LIVE_CHANNELS);
                } finally {
                    pings.interrupt();
                }
            } catch (RuntimeException e) { // whatever it was, this thread must not die
                if (!closed) LOG.warn("Not receiving live messages, retrying: {}", e.toString());
            } finally {
                listening = false;
            }
            try {
                Thread.sleep(RETRY_MS);
            } catch (InterruptedException e) {
                return;
            }
        }
    }

    @Override
    public void close() {
        closed = true;
        Jedis current = connection;
        if (current != null) current.close(); // makes the blocked read fail
    }

    private final class Listener extends JedisPubSub {

        @Override
        public void onPSubscribe(String pattern, int channels) {
            LOG.info("Receiving live messages");
            listening = true;
            onListening.run();
        }

        @Override
        public void onPMessage(String pattern, String channel, String event) {
            onMessage.accept(Integer.parseInt(channel.substring(Topics.LIVE_CHANNEL.length())), event);
        }

        void keepPinging() {
            try {
                while (true) {
                    Thread.sleep(PING_MS);
                    if (listening) ping();
                }
            } catch (InterruptedException | JedisException e) {
                // The listening thread notices a dead connection by itself.
            }
        }
    }
}
