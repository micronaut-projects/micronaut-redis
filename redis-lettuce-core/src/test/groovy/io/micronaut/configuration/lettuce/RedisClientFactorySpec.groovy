package io.micronaut.configuration.lettuce

import io.lettuce.core.RedisClient
import io.lettuce.core.RedisURI
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.metrics.MicrometerOptions
import io.lettuce.core.api.sync.RedisCommands
import io.lettuce.core.support.AsyncPool
import io.micrometer.core.instrument.MeterRegistry
import io.micronaut.context.ApplicationContext
import io.micronaut.context.env.DevelopmentMode
import io.micronaut.inject.qualifiers.Qualifiers
import io.micronaut.redis.test.RedisContainerUtils

import java.util.concurrent.TimeUnit
import java.time.Duration

/**
 * @author Graeme Rocher
 * @since 1.0
 */
class RedisClientFactorySpec extends RedisSpec {

    private static final String MAX_HEAP_SETTING = "maxmemory 256M"

    void "test redis server config by port"() {
        when:
        ApplicationContext applicationContext = ApplicationContext.run('redis.port': RedisContainerUtils.getRedisPort())
        StatefulRedisConnection connection = applicationContext.getBean(StatefulRedisConnection)

        then:
        // tag::commands[]
        RedisCommands<String, String> commands = connection.sync()
        commands.set("foo", "bar")
        commands.get("foo") == "bar"
        // end::commands[]

        cleanup:
        applicationContext.stop()
    }

    void "test redis server config by URI"() {
        when:
        ApplicationContext applicationContext = ApplicationContext.run('redis.uri': RedisContainerUtils.getRedisPort("redis://localhost"))
        StatefulRedisConnection client = applicationContext.getBean(StatefulRedisConnection)
        RedisCommands<?,?> command = client.sync()
        then:
        command.set("foo", "bar")
        command.get("foo") == "bar"

        cleanup:
        applicationContext.stop()
    }

    void "test multi redis server config by URI"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run(['redis.servers.foo.uri': RedisContainerUtils.getRedisPort("redis://localhost"),
                                                                        'redis.servers.foo.client-name': "foo-client-name",
                                                                        'redis.servers.bar.uri': RedisContainerUtils.getRedisPort("redis://localhost")])
        when:
        RedisClient clientFoo = applicationContext.getBean(RedisClient, Qualifiers.byName("foo"))
        RedisURI innerRedisURI = redisUriOf(clientFoo)
        RedisCommands<?,?> commandFoo = clientFoo.connect().sync()

        then:
        innerRedisURI.port == RedisContainerUtils.getRedisPort()
        innerRedisURI.clientName == "foo-client-name"
        commandFoo.info().contains("tcp_port:$RedisContainerUtils.REDIS_PORT")
        commandFoo.set("foo", "bar")
        commandFoo.get("foo") == "bar"

        when:
        RedisClient clientBar = applicationContext.getBean(RedisClient, Qualifiers.byName("bar"))
        RedisURI innerBarRedisURI = redisUriOf(clientBar)
        RedisCommands<?,?> commandBar = clientBar.connect().sync()
        then:
        commandBar.info().contains("tcp_port:$RedisContainerUtils.REDIS_PORT")
        !innerBarRedisURI.clientName

        cleanup:
        applicationContext.stop()
    }

    void "test redis thread pool settings"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': RedisContainerUtils.getRedisPort("redis://localhost"),
                'redis.io-thread-pool-size':10,
                'redis.computation-thread-pool-size':20,
        ])
        when:
        RedisClient client = applicationContext.getBean(RedisClient)

        then:
        client.getResources().computationThreadPoolSize() == 20
        client.getResources().ioThreadPoolSize() == 10

        cleanup:
        applicationContext.stop()
    }

    void "test redis connection pool settings"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': RedisContainerUtils.getRedisPort("redis://localhost"),
                'redis.pool.enabled': true,
                'redis.pool.max-total': 2,
        ])
        AsyncPool<StatefulRedisConnection<String, String>> pool = applicationContext.getBean(AsyncPool)
        StatefulRedisConnection<String, String> first = null
        StatefulRedisConnection<String, String> second = null

        when:
        first = pool.acquire().get(5, TimeUnit.SECONDS)
        second = pool.acquire().get(5, TimeUnit.SECONDS)

        then:
        first != null
        second != null
        !first.is(second)
        first.isOpen()
        second.isOpen()

        when:
        // tag::pooled-connections[]
        first.sync().set("first", "one")
        second.sync().set("second", "two")
        // end::pooled-connections[]

        then:
        first.sync().get("first") == "one"
        second.sync().get("second") == "two"

        cleanup:
        if (first != null) {
            pool.release(first).get(5, TimeUnit.SECONDS)
        }
        if (second != null) {
            pool.release(second).get(5, TimeUnit.SECONDS)
        }
        applicationContext.stop()
    }

    void "test redis client name settings"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': RedisContainerUtils.getRedisPort("redis://localhost"),
                'redis.client-name':"test-name"
        ])
        when:
        RedisClient client = applicationContext.getBean(RedisClient)
        RedisURI innerRedisURI = redisUriOf(client)

        then:
        innerRedisURI.clientName == "test-name"

        cleanup:
        applicationContext.stop()
    }

    void "in development mode the client keeps the library name and version of the URI it copies"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': RedisContainerUtils.getRedisPort("redis://localhost") + "?libraryName=test-lib&libraryVersion=9.9.9",
                (DevelopmentMode.PROPERTY): true
        ])

        when:
        RedisClient client = applicationContext.getBean(RedisClient)
        RedisURI innerRedisURI = redisUriOf(client)

        then: 'the client is the one development mode creates, on a copy of the URI'
        client.getClass() != RedisClient
        !innerRedisURI.is(applicationContext.getBean(AbstractRedisConfiguration).uri.get())
        innerRedisURI.libraryName == "test-lib"
        innerRedisURI.libraryVersion == "9.9.9"

        cleanup:
        applicationContext.stop()
    }

    void "test redis metrics settings"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': RedisContainerUtils.getRedisPort("redis://localhost"),
        ])

        when:
        StatefulRedisConnection client = applicationContext.getBean(StatefulRedisConnection)
        MeterRegistry meterRegistry = applicationContext.getBean(MeterRegistry)
        def command = client.sync()
        command.set("foo", "bar")

        then:
        meterRegistry.getMeters().findAll {it.getId().getName().startsWith("lettuce")}.size() > 0

        cleanup:
        applicationContext.stop()
    }

    void "test redis command latency recorder settings are configurable"() {
        when:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.uri': 'redis://localhost:6379',
                'redis.metrics.command-latency-recorder.histogram': false,
                'redis.metrics.command-latency-recorder.local-distinction': true,
                'redis.metrics.command-latency-recorder.min-latency': '2ms',
                'redis.metrics.command-latency-recorder.max-latency': '3m',
                'redis.metrics.command-latency-recorder.target-percentiles': [0.25d, 0.75d]
        ])

        then:
        def commandLatencyRecorderConfiguration = applicationContext.getBean(AbstractRedisConfiguration.RedisCommandLatencyRecorderConfiguration)
        MicrometerOptions options = commandLatencyRecorderConfiguration.toMicrometerOptions()
        !options.isHistogram()
        options.localDistinction()
        options.minLatency() == Duration.ofMillis(2)
        options.maxLatency() == Duration.ofMinutes(3)
        options.targetPercentiles().toList() == [0.25d, 0.75d]

        cleanup:
        applicationContext.close()
    }

    void "test named redis command latency recorder settings are configurable"() {
        when:
        ApplicationContext applicationContext = ApplicationContext.run([
                'redis.servers.foo.uri': 'redis://localhost:6379',
                'redis.servers.foo.metrics.command-latency-recorder.histogram': false,
                'redis.servers.foo.metrics.command-latency-recorder.target-percentiles': [0.33d, 0.66d]
        ])

        then:
        def commandLatencyRecorderConfiguration = applicationContext.getBean(AbstractRedisConfiguration.RedisCommandLatencyRecorderConfiguration, Qualifiers.byName("foo"))
        MicrometerOptions options = commandLatencyRecorderConfiguration.toMicrometerOptions()
        !options.isHistogram()
        options.targetPercentiles().toList() == [0.33d, 0.66d]

        cleanup:
        applicationContext.close()
    }

    void "test redis client uses defined codec"() {
        when:
        ApplicationContext applicationContext = ApplicationContext.run(
                'spec.name': ByteArrayCodecReplacementFactory.SPEC_NAME,
                'redis.port': RedisContainerUtils.getRedisPort()
        )
        StatefulRedisConnection connection = applicationContext.getBean(StatefulRedisConnection)

        then:
        // tag::commands[]
        final key = "foo".bytes
        final value = "bar".bytes
        RedisCommands<byte[], byte[]> commands = connection.sync()
        commands.set(key, value)
        commands.get(key) == value
        // end::commands[]

        cleanup:
        applicationContext.stop()
    }

    /**
     * The URI a client connects to, read from the field of {@link io.lettuce.core.RedisClient}: the factories create
     * a subclass of it, which owns its resources.
     */
    private static io.lettuce.core.RedisURI redisUriOf(io.lettuce.core.RedisClient client) {
        def field = io.lettuce.core.RedisClient.getDeclaredField('redisURI')
        field.accessible = true
        return (io.lettuce.core.RedisURI) field.get(client)
    }
}
