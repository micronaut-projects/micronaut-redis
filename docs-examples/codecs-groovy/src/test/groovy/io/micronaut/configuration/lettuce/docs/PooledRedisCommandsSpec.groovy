package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.support.AsyncPool
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.spock.annotation.MicronautTest
import jakarta.inject.Inject

import java.util.concurrent.CompletableFuture

@Property(name = "redis.pool.enabled", value = "true")
@MicronautTest
class PooledRedisCommandsSpec extends AbstractRedisTest {

    @Inject
    PooledRedisCommands pooledRedisCommands

    @Inject
    StatefulRedisConnection<String, String> connection

    void "test pooled commands"() {
        when:
        pooledRedisCommands.commands()

        then:
        connection.sync().get("first") == "one"
    }

    void "test a connection provided after the wait is returned to the pool"() {
        given:
        def acquired = new CompletableFuture<StatefulRedisConnection<String, String>>()
        def pool = Mock(AsyncPool)
        def commands = new PooledRedisCommands(pool: pool)

        when: "an interrupted thread stops waiting at once, as it does after the timeout"
        Thread.currentThread().interrupt()
        commands.commands()

        then:
        thrown(InterruptedException)
        1 * pool.acquire() >> acquired
        0 * pool.release(_)

        when:
        acquired.complete(connection)

        then:
        1 * pool.release(connection) >> CompletableFuture.completedFuture(null)
    }
}
