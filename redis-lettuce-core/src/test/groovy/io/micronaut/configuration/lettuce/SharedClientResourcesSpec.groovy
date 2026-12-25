package io.micronaut.configuration.lettuce

import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.cluster.RedisClusterClient
import io.lettuce.core.metrics.CommandLatencyCollector
import io.lettuce.core.resource.ClientResources
import io.lettuce.core.resource.DefaultClientResources
import io.micronaut.context.ApplicationContext
import io.micronaut.context.annotation.Bean
import io.micronaut.context.annotation.Factory
import io.micronaut.context.annotation.Requires
import io.micronaut.context.env.DevelopmentMode
import io.micronaut.inject.qualifiers.Qualifiers
import io.micronaut.redis.test.RedisContainerUtils
import jakarta.inject.Singleton
import spock.lang.Specification
import spock.lang.Timeout

import java.lang.reflect.InvocationHandler
import java.lang.reflect.Proxy
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/**
 * In development mode a client shuts down the resources built for it. What they share with the {@link ClientResources}
 * bean they are derived from is used by the other clients too, so only the bean shuts it down.
 */
@Timeout(60)
class SharedClientResourcesSpec extends Specification {

    void "in development mode a client with an open connection shuts down after another client on the same resources"() {
        given:
        String uri = RedisContainerUtils.getRedisPort('redis://localhost')
        ApplicationContext context = start('redis.uri': uri, 'redis.servers.other.uri': uri)
        RedisClient first = context.getBean(RedisClient, Qualifiers.byName('other'))
        RedisClient second = context.getBean(RedisClient)
        StatefulRedisConnection<String, String> connection = second.connect()

        when:
        first.shutdownAsync().get(10, TimeUnit.SECONDS)
        second.shutdownAsync().get(10, TimeUnit.SECONDS)

        then: 'the second shutdown completes, which it never did when the first one stopped the shared event executor'
        noExceptionThrown()
        !connection.isOpen()

        cleanup:
        stop(context)
    }

    void "in development mode a client that shuts down leaves what it shares with the other clients running"() {
        given:
        String uri = RedisContainerUtils.getRedisPort('redis://localhost')
        ApplicationContext context = start('redis.uri': uri, 'redis.servers.other.uri': uri)
        SharedResourcesFactory factory = context.getBean(SharedResourcesFactory)
        ClientResources shared = context.getBean(ClientResources)
        RedisClient first = context.getBean(RedisClient, Qualifiers.byName('other'))
        RedisClient second = context.getBean(RedisClient)
        StatefulRedisConnection<String, String> connection = second.connect()

        expect: 'both clients are built on the resources of the bean'
        first.resources.eventExecutorGroup().is(shared.eventExecutorGroup())
        second.resources.eventExecutorGroup().is(shared.eventExecutorGroup())

        when:
        first.shutdownAsync().get(10, TimeUnit.SECONDS)

        then:
        isRunning(shared, factory)
        connection.sync().ping() == 'PONG'

        when:
        boolean stopped = stop(context)

        then: 'the resources shut down with their bean'
        stopped
        shared.eventExecutorGroup().isShuttingDown()

        and: 'but for the recorder, which the application gave them'
        factory.recorderShutdowns.get() == 0

        cleanup:
        stop(context)
        shared?.shutdown()
    }

    void "in development mode a cluster client that shuts down leaves the resources of the bean running"() {
        given:
        ApplicationContext context = start('redis.uris': ['redis://localhost:7000', 'redis://localhost:7001'])
        SharedResourcesFactory factory = context.getBean(SharedResourcesFactory)
        ClientResources shared = context.getBean(ClientResources)
        RedisClusterClient client = context.getBean(RedisClusterClient)

        expect:
        client.resources.eventExecutorGroup().is(shared.eventExecutorGroup())

        when:
        client.shutdownAsync().get(10, TimeUnit.SECONDS)

        then:
        isRunning(shared, factory)

        when:
        boolean stopped = stop(context)

        then:
        stopped
        shared.eventExecutorGroup().isShuttingDown()

        and: 'but for the recorder, which the application gave them'
        factory.recorderShutdowns.get() == 0

        cleanup:
        stop(context)
        shared?.shutdown()
    }

    private static ApplicationContext start(Map<String, Object> properties) {
        ApplicationContext.run(properties + ['spec.name': 'SharedClientResourcesSpec', (DevelopmentMode.PROPERTY): true])
    }

    /**
     * Stops the context, if it still runs, but does not wait forever for a client that never shuts down.
     *
     * @return Whether the context stopped in time
     */
    private static boolean stop(ApplicationContext context) {
        if (context == null || !context.isRunning()) {
            return true
        }
        Thread thread = Thread.startDaemon('stop-context') { context.stop() }
        thread.join(TimeUnit.SECONDS.toMillis(10))
        return !thread.alive
    }

    private static void isRunning(ClientResources resources, SharedResourcesFactory factory) {
        assert !resources.eventExecutorGroup().isShuttingDown()
        // a stopped timer accepts no timeout
        assert resources.timer().newTimeout({ }, 1, TimeUnit.MILLISECONDS) != null
        assert factory.recorderShutdowns.get() == 0
    }

    @Factory
    @Requires(property = 'spec.name', value = 'SharedClientResourcesSpec')
    static class SharedResourcesFactory {
        final AtomicInteger recorderShutdowns = new AtomicInteger()

        @Bean(preDestroy = 'shutdown')
        @Singleton
        ClientResources clientResources() {
            InvocationHandler handler = { proxy, method, args ->
                if (method.name == 'shutdown') {
                    recorderShutdowns.incrementAndGet()
                }
                method.returnType == boolean ? false : null
            }
            CommandLatencyCollector recorder = (CommandLatencyCollector) Proxy.newProxyInstance(
                    CommandLatencyCollector.classLoader, [CommandLatencyCollector] as Class[], handler)
            DefaultClientResources.builder().commandLatencyRecorder(recorder).build()
        }
    }
}
