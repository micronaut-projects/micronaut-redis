package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.support.AsyncPool
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture

@Property(name = "redis.pool.enabled", value = "true")
@MicronautTest
class PooledRedisCommandsTest : AbstractRedisTest() {

    @Inject
    lateinit var pooledRedisCommands: PooledRedisCommands

    @Inject
    lateinit var connection: StatefulRedisConnection<String, String>

    @Test
    fun testPooledCommands() {
        pooledRedisCommands.commands()

        assertEquals("one", connection.sync().get("first"))
    }

    @Test
    fun testConnectionProvidedAfterTheWaitIsReturnedToThePool() {
        val acquired = CompletableFuture<StatefulRedisConnection<String, String>>()
        val released = mutableListOf<StatefulRedisConnection<String, String>>()
        val commands = PooledRedisCommands()
        commands.pool = object : AsyncPool<StatefulRedisConnection<String, String>> {
            override fun acquire() = acquired

            override fun release(connection: StatefulRedisConnection<String, String>): CompletableFuture<Void> {
                released.add(connection)
                return CompletableFuture.completedFuture(null)
            }

            override fun clear() = Unit

            override fun clearAsync(): CompletableFuture<Void> = CompletableFuture.completedFuture(null)

            override fun close() = Unit

            override fun closeAsync(): CompletableFuture<Void> = CompletableFuture.completedFuture(null)
        }

        // An interrupted thread stops waiting at once, as it does after the timeout
        Thread.currentThread().interrupt()
        assertThrows(InterruptedException::class.java) { commands.commands() }
        assertTrue(released.isEmpty())

        acquired.complete(connection)
        assertEquals(listOf(connection), released)
    }
}
