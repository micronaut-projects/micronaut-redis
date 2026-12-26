package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.support.AsyncPool
import io.micronaut.context.annotation.Requires
import jakarta.inject.Inject
import jakarta.inject.Singleton
import java.util.concurrent.TimeUnit

@Requires(property = "redis.pool.enabled", value = "true")
@Singleton
class PooledRedisCommands {

    // tag::pool[]
    @Inject
    lateinit var pool: AsyncPool<StatefulRedisConnection<String, String>>

    fun commands() {
        val acquired = pool.acquire()
        val connection = try {
            acquired.get(5, TimeUnit.SECONDS)
        } catch (e: Exception) {
            // The pool may still provide the connection later, so give it back then
            acquired.thenAccept { late -> pool.release(late) }
            throw e
        }
        try {
            connection.sync().set("first", "one")
        } finally {
            pool.release(connection).get(5, TimeUnit.SECONDS)
        }
    }
    // end::pool[]
}
