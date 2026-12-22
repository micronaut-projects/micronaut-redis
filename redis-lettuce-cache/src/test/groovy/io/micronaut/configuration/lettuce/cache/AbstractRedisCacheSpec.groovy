package io.micronaut.configuration.lettuce.cache

import io.lettuce.core.KeyScanCursor
import io.lettuce.core.ScanArgs
import io.lettuce.core.ScanCursor
import io.lettuce.core.api.StatefulConnection
import io.lettuce.core.api.async.RedisAsyncCommands
import io.lettuce.core.api.async.RedisKeyAsyncCommands
import io.lettuce.core.api.sync.RedisCommands
import io.lettuce.core.api.sync.RedisKeyCommands
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection
import io.lettuce.core.cluster.api.async.AsyncNodeSelection
import io.lettuce.core.cluster.api.async.RedisAdvancedClusterAsyncCommands
import io.lettuce.core.cluster.api.sync.NodeSelection
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands
import io.lettuce.core.cluster.models.partitions.RedisClusterNode
import io.lettuce.core.protocol.AsyncCommand
import io.lettuce.core.protocol.RedisCommand
import io.micronaut.context.ApplicationContext
import io.micronaut.cache.serialize.DefaultStringKeySerializer
import io.micronaut.context.BeanLocator
import io.micronaut.context.exceptions.NonUniqueBeanException
import io.micronaut.core.convert.ConversionService
import io.micronaut.core.serialize.ObjectSerializer
import io.micronaut.core.serialize.exceptions.SerializationException
import io.micronaut.core.type.Argument
import io.micronaut.retry.RetryOperationsFactory
import io.micronaut.runtime.ApplicationConfiguration
import spock.lang.Specification

import java.nio.charset.StandardCharsets
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.Executors
import java.util.concurrent.ScheduledExecutorService
import java.util.function.Supplier
import java.io.InputStream
import java.io.OutputStream

class AbstractRedisCacheSpec extends Specification {

    void "uses an ObjectSerializer bean as the default value serializer"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        ApplicationContext applicationContext = ApplicationContext.run()
        def cache = new TestRedisCache(applicationContext, scheduler, 0, 0, null, null)

        expect:
        cache.defaultValueSerializer.is(applicationContext.getBean(ObjectSerializer))

        cleanup:
        cache.close()
        applicationContext.close()
    }

    void "cache-specific serializer takes precedence without a default serializer bean"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        RedisCacheConfiguration configuration = TestRedisCache.configuration(null, null)
        configuration.setValueSerializer(TestObjectSerializer)
        ApplicationContext applicationContext = applicationContextWithoutObjectSerializer()

        when:
        def cache = new TestRedisCache(applicationContext, scheduler, new DefaultRedisCacheConfiguration(new ApplicationConfiguration()), configuration)

        then:
        cache.defaultValueSerializer instanceof TestObjectSerializer

        cleanup:
        cache.close()
        applicationContext.close()
    }

    void "default cache serializer takes precedence without a default serializer bean"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        DefaultRedisCacheConfiguration defaultConfiguration = new DefaultRedisCacheConfiguration(new ApplicationConfiguration())
        defaultConfiguration.setValueSerializer(TestObjectSerializer)
        ApplicationContext applicationContext = applicationContextWithoutObjectSerializer()

        when:
        def cache = new TestRedisCache(applicationContext, scheduler, defaultConfiguration, TestRedisCache.configuration(null, null))

        then:
        cache.defaultValueSerializer instanceof TestObjectSerializer

        cleanup:
        cache.close()
        applicationContext.close()
    }

    void "fails when no value serializer is configured or present in the bean context"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        ApplicationContext applicationContext = applicationContextWithoutObjectSerializer()

        when:
        new TestRedisCache(applicationContext, scheduler, 0, 0, null, null)

        then:
        def e = thrown(io.micronaut.context.exceptions.ConfigurationException)
        e.message.startsWith("No ObjectSerializer bean configured")

        cleanup:
        scheduler.shutdownNow()
        applicationContext.close()
    }

    void "fails when a configured value serializer cannot be created"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        RedisCacheConfiguration configuration = TestRedisCache.configuration(null, null)
        configuration.setValueSerializer((Class) UninstantiableSerializer)
        ApplicationContext applicationContext = ApplicationContext.run()

        when:
        new TestRedisCache(applicationContext, scheduler, new DefaultRedisCacheConfiguration(new ApplicationConfiguration()), configuration)

        then:
        def e = thrown(io.micronaut.context.exceptions.ConfigurationException)
        e.message.contains("value-serializer")

        cleanup:
        scheduler.shutdownNow()
        applicationContext.close()
    }

    void "fails with a configuration error when several ObjectSerializer beans exist"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        BeanLocator beanLocator = Stub(BeanLocator) {
            findBean(ObjectSerializer) >> { throw new NonUniqueBeanException(ObjectSerializer, [].iterator()) }
            findOrInstantiateBean(_ as Class) >> Optional.empty()
        }

        when:
        new TestRedisCache(beanLocator, scheduler, 0, 0, null, null)

        then:
        def e = thrown(io.micronaut.context.exceptions.ConfigurationException)
        e.message.startsWith("Multiple ObjectSerializer beans found")

        cleanup:
        scheduler.shutdownNow()
    }

    void "does not use a key serializer bean for values"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        ObjectSerializer keySerializer = new DefaultStringKeySerializer("test", StandardCharsets.UTF_8, ConversionService.SHARED)
        BeanLocator beanLocator = Stub(BeanLocator) {
            findBean(ObjectSerializer) >> Optional.of(keySerializer)
            findOrInstantiateBean(_ as Class) >> Optional.empty()
        }

        when:
        new TestRedisCache(beanLocator, scheduler, 0, 0, null, null)

        then:
        def e = thrown(io.micronaut.context.exceptions.ConfigurationException)
        e.message.startsWith("The only ObjectSerializer bean is a key serializer")

        cleanup:
        scheduler.shutdownNow()
    }

    void "treats values the serializer cannot read as a cache miss"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        ObjectSerializer failing = Stub(ObjectSerializer) {
            deserialize(_ as byte[], _ as Argument) >> { throw new SerializationException("bad data") }
        }
        BeanLocator beanLocator = Stub(BeanLocator) {
            findBean(ObjectSerializer) >> Optional.of(failing)
            findOrInstantiateBean(_ as Class) >> Optional.empty()
        }
        def cache = new TestRedisCache(beanLocator, scheduler, 0, 0, null, null)

        expect:
        !cache.readValue([0xAC, 0xED, 0x00, 0x05] as byte[], Argument.of(String)).isPresent()

        cleanup:
        cache.close()
    }

    private static ApplicationContext applicationContextWithoutObjectSerializer() {
        return ApplicationContext.builder()
                .beansPredicate({ reference -> !ObjectSerializer.isAssignableFrom(reference.beanType) })
                .start()
    }

    void "cache-specific read retries override default configuration"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 1, 0, 2, null)
        int attempts = 0

        when:
        String result = cache.executeReadOperation({
            attempts++
            if (attempts < 3) {
                throw new RuntimeException("temporary read failure")
            }
            return "value"
        })

        then:
        result == "value"
        attempts == 3

        cleanup:
        cache.close()
    }

    void "sync insert stops after configured retries"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 0, 1, null, 1)
        int attempts = 0

        when:
        cache.executeInsertOperation({
            attempts++
            throw new RuntimeException("temporary write failure")
        })

        then:
        RuntimeException e = thrown()
        e.message == "temporary write failure"
        attempts == 2

        cleanup:
        cache.close()
    }

    void "async read uses default retry configuration"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 2, 0, null, null)
        int attempts = 0

        when:
        String result = cache.executeReadAsyncOperation({
            attempts++
            if (attempts < 3) {
                return failedFuture("temporary read failure")
            }
            return CompletableFuture.completedFuture("value")
        }).join()

        then:
        result == "value"
        attempts == 3

        cleanup:
        cache.close()
    }

    void "async insert stops after configured retries"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 0, 0, null, 2)
        int attempts = 0

        when:
        cache.executeInsertAsyncOperation({
            attempts++
            return failedFuture("temporary write failure")
        }).join()

        then:
        CompletionException e = thrown()
        e.cause.message == "temporary write failure"
        attempts == 3

        cleanup:
        cache.close()
    }

    void "cluster sync key scan aggregates keys from all upstream nodes"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 0, 0, null, null)
        def connection = Mock(StatefulRedisClusterConnection<byte[], byte[]>)
        def clusterCommands = Mock(RedisAdvancedClusterCommands<byte[], byte[]>)
        def nodeSelection = Mock(NodeSelection<byte[], byte[]>)
        def node1 = Mock(RedisCommands<byte[], byte[]>)
        def node2 = Mock(RedisCommands<byte[], byte[]>)
        def upstreamA = RedisClusterNode.of("upstream-a")
        def upstreamB = RedisClusterNode.of("upstream-b")

        when:
        def keys = cache.collectInvalidateKeys(connection, Mock(RedisKeyCommands<byte[], byte[]>), "test:*".bytes)

        then:
        1 * connection.sync() >> clusterCommands
        1 * clusterCommands.upstream() >> nodeSelection
        1 * nodeSelection.asMap() >> [(upstreamA): node1, (upstreamB): node2]
        1 * node1.scan(_ as ScanArgs) >> finishedKeyScanCursor("test:one".bytes)
        1 * node2.scan(_ as ScanArgs) >> finishedKeyScanCursor("test:two".bytes, "test:three".bytes)
        keys == ["test:one".bytes, "test:two".bytes, "test:three".bytes]

        cleanup:
        cache.close()
    }

    void "cluster async key scan aggregates keys from all upstream nodes"() {
        given:
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor()
        def cache = new TestRedisCache(stubBeanLocator(scheduler), scheduler, 0, 0, null, null)
        def connection = Mock(StatefulRedisClusterConnection<byte[], byte[]>)
        def clusterCommands = Mock(RedisAdvancedClusterAsyncCommands<byte[], byte[]>)
        def nodeSelection = Mock(AsyncNodeSelection<byte[], byte[]>)
        def node1 = Mock(RedisAsyncCommands<byte[], byte[]>)
        def node2 = Mock(RedisAsyncCommands<byte[], byte[]>)
        def upstreamA = RedisClusterNode.of("upstream-a")
        def upstreamB = RedisClusterNode.of("upstream-b")

        when:
        def keys = cache.collectInvalidateKeysAsync(connection, Mock(RedisKeyAsyncCommands<byte[], byte[]>), "test:*".bytes)
            .toCompletableFuture()
            .join()

        then:
        1 * connection.async() >> clusterCommands
        1 * clusterCommands.upstream() >> nodeSelection
        1 * nodeSelection.asMap() >> [(upstreamA): node1, (upstreamB): node2]
        1 * node1.scan(_ as ScanCursor, _ as ScanArgs) >> completedRedisFuture(finishedKeyScanCursor("test:one".bytes))
        1 * node2.scan(_ as ScanCursor, _ as ScanArgs) >> completedRedisFuture(finishedKeyScanCursor("test:two".bytes, "test:three".bytes))
        keys == ["test:one".bytes, "test:two".bytes, "test:three".bytes]

        cleanup:
        cache.close()
    }

    private BeanLocator stubBeanLocator(ScheduledExecutorService scheduler) {
        RetryOperationsFactory retryOperationsFactory = RetryOperationsFactory.create(scheduler)
        ObjectSerializer objectSerializer = Stub()
        Stub(BeanLocator) {
            findBean(ObjectSerializer) >> Optional.of(objectSerializer)
            findOrInstantiateBean(_ as Class) >> { Class type ->
                if (type == RetryOperationsFactory) {
                    return Optional.of(retryOperationsFactory)
                }
                return Optional.empty()
            }
        }
    }

    private static <T> CompletableFuture<T> failedFuture(String message) {
        CompletableFuture<T> future = new CompletableFuture<>()
        future.completeExceptionally(new RuntimeException(message))
        return future
    }

    private static final class TestRedisCache extends AbstractRedisCache<Object> {
        private final ScheduledExecutorService scheduler

        TestRedisCache(BeanLocator beanLocator, ScheduledExecutorService scheduler, Integer defaultReadRetries, Integer defaultInsertRetries, Integer cacheReadRetries, Integer cacheInsertRetries) {
            this(beanLocator, scheduler, defaultConfiguration(defaultReadRetries, defaultInsertRetries), configuration(cacheReadRetries, cacheInsertRetries))
        }

        TestRedisCache(BeanLocator beanLocator, ScheduledExecutorService scheduler, DefaultRedisCacheConfiguration defaultConfiguration, RedisCacheConfiguration configuration) {
            super(defaultConfiguration, configuration, ConversionService.SHARED, beanLocator)
            this.scheduler = scheduler
        }

        @Override
        String getName() {
            return "test"
        }

        @Override
        Object getNativeCache() {
            return new Object()
        }

        @Override
        def <T> T get(Object key, Argument<T> requiredType, Supplier<T> supplier) {
            throw new UnsupportedOperationException("not used in test")
        }

        @Override
        protected <T> Optional<T> getValue(Argument<T> requiredType, byte[] serializedKey) {
            return Optional.empty()
        }

        @Override
        protected <T> void putValue(byte[] serializedKey, T value) {
        }

        @Override
        void invalidate(Object key) {
        }

        @Override
        void invalidateAll() {
        }

        @Override
        void close() {
            scheduler.shutdownNow()
        }

        <T> T executeReadOperation(Supplier<T> supplier) {
            return executeRead(supplier)
        }

        <T> T executeInsertOperation(Supplier<T> supplier) {
            return executeInsert(supplier)
        }

        <T> CompletableFuture<T> executeReadAsyncOperation(Supplier<CompletionStage<T>> supplier) {
            return executeReadAsync(supplier).toCompletableFuture()
        }

        <T> CompletableFuture<T> executeInsertAsyncOperation(Supplier<CompletionStage<T>> supplier) {
            return executeInsertAsync(supplier).toCompletableFuture()
        }

        ObjectSerializer getDefaultValueSerializer() {
            return valueSerializer
        }

        def <T> Optional<T> readValue(byte[] data, Argument<T> type) {
            return deserializeValue(data, type)
        }

        List<byte[]> collectInvalidateKeys(StatefulConnection<byte[], byte[]> connection,
                                          RedisKeyCommands<byte[], byte[]> redisKeyCommands,
                                          byte[] pattern) {
            return allKeys(connection, redisKeyCommands, pattern)
        }

        CompletionStage<List<byte[]>> collectInvalidateKeysAsync(StatefulConnection<byte[], byte[]> connection,
                                                                 RedisKeyAsyncCommands<byte[], byte[]> redisKeyCommands,
                                                                 byte[] pattern) {
            return allKeys(connection, redisKeyCommands, pattern)
        }

        static RedisCacheConfiguration configuration(Integer readRetries, Integer insertRetries) {
            ApplicationConfiguration applicationConfiguration = new ApplicationConfiguration()
            RedisCacheConfiguration configuration = new RedisCacheConfiguration("test", applicationConfiguration)
            if (readRetries != null) {
                configuration.setReadRetries(readRetries)
            }
            if (insertRetries != null) {
                configuration.setInsertRetries(insertRetries)
            }
            return configuration
        }

        private static DefaultRedisCacheConfiguration defaultConfiguration(Integer readRetries, Integer insertRetries) {
            ApplicationConfiguration applicationConfiguration = new ApplicationConfiguration()
            DefaultRedisCacheConfiguration configuration = new DefaultRedisCacheConfiguration(applicationConfiguration)
            if (readRetries != null) {
                configuration.setReadRetries(readRetries)
            }
            if (insertRetries != null) {
                configuration.setInsertRetries(insertRetries)
            }
            return configuration
        }
    }

    private static final class TestObjectSerializer implements ObjectSerializer {
        @Override
        void serialize(Object object, OutputStream outputStream) {
        }

        @Override
        def <T> Optional<T> deserialize(InputStream inputStream, Class<T> requiredType) {
            return Optional.empty()
        }
    }

    private static KeyScanCursor<byte[]> finishedKeyScanCursor(byte[]... keys) {
        KeyScanCursor<byte[]> cursor = new KeyScanCursor<>()
        cursor.setCursor("0")
        cursor.setFinished(true)
        cursor.getKeys().addAll(keys.toList())
        return cursor
    }

    private AsyncCommand<byte[], byte[], KeyScanCursor<byte[]>> completedRedisFuture(KeyScanCursor<byte[]> cursor) {
        RedisCommand<byte[], byte[], KeyScanCursor<byte[]>> command = Mock()
        AsyncCommand<byte[], byte[], KeyScanCursor<byte[]>> future = new AsyncCommand<>(command)
        future.complete(cursor)
        return future
    }

    static final class UninstantiableSerializer implements ObjectSerializer {
        UninstantiableSerializer(String required) {
        }

        @Override
        void serialize(Object object, OutputStream outputStream) {
        }

        @Override
        def <T> Optional<T> deserialize(InputStream inputStream, Class<T> requiredType) {
            return Optional.empty()
        }
    }
}
