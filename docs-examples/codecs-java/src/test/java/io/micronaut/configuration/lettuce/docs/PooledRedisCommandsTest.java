package io.micronaut.configuration.lettuce.docs;

import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.support.AsyncPool;
import io.micronaut.context.annotation.Property;
import io.micronaut.test.extensions.junit5.annotation.MicronautTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Property(name = "redis.pool.enabled", value = "true")
@MicronautTest
class PooledRedisCommandsTest extends AbstractRedisTest {

    @Inject
    PooledRedisCommands pooledRedisCommands;

    @Inject
    StatefulRedisConnection<String, String> connection;

    @Test
    void testPooledCommands() throws Exception {
        pooledRedisCommands.commands();

        assertEquals("one", connection.sync().get("first"));
    }

    @Test
    void testConnectionProvidedAfterTheWaitIsReturnedToThePool() {
        var acquired = new CompletableFuture<StatefulRedisConnection<String, String>>();
        var released = new ArrayList<StatefulRedisConnection<String, String>>();
        var commands = new PooledRedisCommands();
        commands.pool = new AsyncPool<>() {
            @Override
            public CompletableFuture<StatefulRedisConnection<String, String>> acquire() {
                return acquired;
            }

            @Override
            public CompletableFuture<Void> release(StatefulRedisConnection<String, String> connection) {
                released.add(connection);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void clear() {
            }

            @Override
            public CompletableFuture<Void> clearAsync() {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void close() {
            }

            @Override
            public CompletableFuture<Void> closeAsync() {
                return CompletableFuture.completedFuture(null);
            }
        };

        // An interrupted thread stops waiting at once, as it does after the timeout
        Thread.currentThread().interrupt();
        assertThrows(InterruptedException.class, commands::commands);
        assertTrue(released.isEmpty());

        acquired.complete(connection);
        assertEquals(List.of(connection), released);
    }
}
