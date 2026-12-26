package io.micronaut.configuration.lettuce.docs

import groovy.transform.CompileStatic
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.support.AsyncPool
import io.micronaut.context.annotation.Requires
import jakarta.inject.Inject
import jakarta.inject.Singleton

import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

@Requires(property = "redis.pool.enabled", value = "true")
@CompileStatic
@Singleton
final class PooledRedisCommands {

    // tag::pool[]
    @Inject AsyncPool<StatefulRedisConnection<String, String>> pool

    void commands() {
        CompletableFuture<StatefulRedisConnection<String, String>> acquired = pool.acquire()
        StatefulRedisConnection<String, String> connection
        try {
            connection = acquired.get(5, TimeUnit.SECONDS)
        } catch (Exception e) {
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
