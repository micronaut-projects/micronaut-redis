package io.micronaut.configuration.lettuce.cache

import groovy.transform.Canonical
import io.lettuce.core.api.StatefulConnection
import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.api.async.RedisStringAsyncCommands
import io.lettuce.core.protocol.AsyncCommand
import io.lettuce.core.protocol.RedisCommand
import io.micronaut.configuration.lettuce.RedisModuleConnections
import io.micronaut.configuration.lettuce.RedisSpec
import io.micronaut.context.ApplicationContext
import io.micronaut.context.BeanLocator
import io.micronaut.context.exceptions.ConfigurationException
import io.micronaut.core.convert.ConversionService
import io.micronaut.core.type.Argument
import io.micronaut.inject.qualifiers.Qualifiers
import io.micronaut.redis.test.RedisContainerUtils
import io.micronaut.runtime.ApplicationConfiguration
import spock.lang.Requires

import java.lang.reflect.Field
import java.lang.reflect.Modifier
import java.nio.charset.Charset
import java.nio.charset.StandardCharsets
import java.util.concurrent.ExecutionException

/**
 * @author Graeme Rocher
 * @since 1.0
 */
class RedisCacheSpec extends RedisSpec {

    ApplicationContext createApplicationContext() {
        ApplicationContext.run(
                'redis.port': RedisContainerUtils.getRedisPort(),
                'redis.caches.test.enabled': 'true',
                'redis.caches.test.invalidate-scan-count': 2
        )
    }

    void "test read/write object from redis sync cache"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))

        then:
        redisCache != null
        redisCache.getNativeCache() instanceof StatefulRedisConnection

        when:
        redisCache.put("test", new Foo(name: "test"))
        redisCache.put("two", new Foo(name: "two"))
        redisCache.put("test-list", [new Foo(name: "abc")] as List<Foo>)
        redisCache.put("three", 3)
        redisCache.put("four", "four")
        Foo foo = redisCache.get("test", Foo).get()
        then:
        foo != null
        foo.name == 'test'
        redisCache.async().get("two", Foo.class).get().get().name == "two"
        redisCache.async().get("three", Integer.class).get().get() == 3
        redisCache.async().get("four", String.class).get().get() == "four"
        redisCache.async().get("test-list", Argument.listOf(Foo)).get().get().get(0) instanceof Foo
        redisCache.async().get("test-list", Argument.listOf(Foo)).get().get().get(0).name == "abc"

        when:
        redisCache.invalidate("test")

        then:
        !redisCache.get("test", Foo).isPresent()
        !redisCache.async().get("test", Foo).get().isPresent()
        redisCache.get("two", Foo).isPresent()

        when:
        redisCache.async().put("three", new Foo(name: "three")).get()
        Foo two = redisCache.async().get("two", Foo, {-> new Foo(name: "two")}).get()
        Foo created = redisCache.async().get("new", Foo, {-> new Foo(name: "new")}).get()

        then:
        two != null
        created != null
        created.name == "new"
        redisCache.get("three", Foo).isPresent()
        redisCache.async().get("three", Foo).get().isPresent()
        redisCache.get("new", Foo).isPresent()

        when:
        redisCache.async().invalidate("three").get()

        then:
        !redisCache.async().get("three", Foo).get().isPresent()
        redisCache.get("new", Foo).isPresent()

        when:
        redisCache.invalidateAll()

        then:
        !redisCache.get("test", Foo).isPresent()
        !redisCache.get("two", Foo).isPresent()
        !redisCache.get("new", Foo).isPresent()
        !redisCache.get("four", Foo).isPresent()

        then:
        // invalidate an empty cache should not fail
        redisCache.invalidateAll()

        cleanup:
        applicationContext.stop()
    }

    void "test values written with Java serialization are treated as a cache miss"() {
        given:
        ApplicationContext applicationContext = createApplicationContext()
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        def commands = ((StatefulRedisConnection<byte[], byte[]>) redisCache.nativeCache).sync()
        def bytes = new ByteArrayOutputStream()
        new ObjectOutputStream(bytes).withCloseable { it.writeObject(new Foo(name: "legacy")) }
        byte[] legacy = bytes.toByteArray()
        commands.set("test:sync".getBytes(StandardCharsets.UTF_8), legacy)
        commands.set("test:async".getBytes(StandardCharsets.UTF_8), legacy)
        commands.set("test:plain".getBytes(StandardCharsets.UTF_8), legacy)

        expect:
        !redisCache.get("plain", Foo).isPresent()
        !redisCache.async().get("plain", Foo).get().isPresent()
        redisCache.get("sync", Foo, { -> new Foo(name: "fresh") }).name == "fresh"
        redisCache.get("sync", Foo).get().name == "fresh"
        redisCache.async().get("async", Foo, { -> new Foo(name: "fresh-async") }).get().name == "fresh-async"
        redisCache.get("async", Foo).get().name == "fresh-async"

        cleanup:
        redisCache.invalidateAll()
        applicationContext.stop()
    }

    void "test creating expiration after write policy that is not of type ExpirationAfterWritePolicy"() {
        given:
        ApplicationContext applicationContext = createApplicationContext()

        ApplicationConfiguration appConfig = new ApplicationConfiguration()
        appConfig.setDefaultCharset(Charset.defaultCharset())
        RedisCacheConfiguration cacheConfig = new RedisCacheConfiguration("test3", appConfig)
        cacheConfig.setExpirationAfterWritePolicy("io.micronaut.configuration.lettuce.cache.TimeService")

        when:
        new RedisCache(
                new DefaultRedisCacheConfiguration(appConfig),
                cacheConfig,
                ConversionService.SHARED,
                applicationContext.getBean(BeanLocator.class)
        )

        then:
        thrown ConfigurationException

        cleanup:
        applicationContext.stop()
    }

    void "test creating expiration after write policy that does not exist"() {
        given:
        ApplicationContext applicationContext = createApplicationContext()

        ApplicationConfiguration appConfig = new ApplicationConfiguration()
        appConfig.setDefaultCharset(Charset.defaultCharset())
        RedisCacheConfiguration cacheConfig = new RedisCacheConfiguration("test3", appConfig)
        cacheConfig.setExpirationAfterWritePolicy("io.micronaut.configuration.lettuce.cache.MissingClass")

        when:
        new RedisCache(
                new DefaultRedisCacheConfiguration(appConfig),
                cacheConfig,
                ConversionService.SHARED,
                applicationContext.getBean(BeanLocator.class)
        )

        then:
        thrown ConfigurationException

        cleanup:
        applicationContext.stop()
    }

    void "test creating expiration after write policy that exists but has no bean"() {
        given:
        ApplicationContext applicationContext = createApplicationContext()

        ApplicationConfiguration appConfig = new ApplicationConfiguration()
        appConfig.setDefaultCharset(Charset.defaultCharset())
        RedisCacheConfiguration cacheConfig = new RedisCacheConfiguration("test3", appConfig)
        cacheConfig.setExpirationAfterWritePolicy("java.math.BigDecimal")

        when:
        new RedisCache(
                new DefaultRedisCacheConfiguration(appConfig),
                cacheConfig,
                ConversionService.SHARED,
                applicationContext.getBean(BeanLocator.class)
        )

        then:
        thrown ConfigurationException

        cleanup:
        applicationContext.stop()
    }

    void "test invalidateAll with redis sync cache that is already empty"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        redisCache.invalidateAll()

        then:
        noExceptionThrown()

        cleanup:
        applicationContext.stop()
    }

    void "test invalidateAll with redis sync cache"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        RedisCacheConfiguration config = applicationContext.getBean(RedisCacheConfiguration, Qualifiers.byName("test"))

        then:
        redisCache != null
        redisCache.getNativeCache() instanceof StatefulRedisConnection
        config.invalidateScanCount.get() == 2L

        when:
        for( var i = 0; i < 100; i++) {
            redisCache.put(i.toString(), new Foo(name: "$i"))
        }

        then:
        for( var i = 0; i < 100; i++) {
            redisCache.get(i.toString(), Foo).isPresent()
        }

        when:
        redisCache.invalidateAll()

        then:
        for( var i = 0; i < 100; i++) {
            !redisCache.get(i.toString(), Foo).isPresent()
        }

        cleanup:
        applicationContext.stop()
    }

    void "test cache namespace prefixes keys and scopes invalidateAll"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run(
                'redis.port': RedisContainerUtils.getRedisPort(),
                'redis.cache.namespace': 'tenant-a',
                'redis.caches.test.enabled': 'true',
                'redis.caches.test.invalidate-scan-count': 2
        )
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        def commands = ((StatefulRedisConnection<byte[], byte[]>) redisCache.nativeCache).sync()

        when:
        redisCache.put("alpha", "one")
        commands.set("tenant-b:test:alpha".getBytes(StandardCharsets.UTF_8), "two".getBytes(StandardCharsets.UTF_8))

        then:
        redisCache.get("alpha", String).orElse(null) == "one"
        commands.get("tenant-a:test:alpha".getBytes(StandardCharsets.UTF_8)) != null
        commands.get("tenant-b:test:alpha".getBytes(StandardCharsets.UTF_8)) != null

        when:
        redisCache.invalidateAll()

        then:
        !redisCache.get("alpha", String).isPresent()
        commands.get("tenant-a:test:alpha".getBytes(StandardCharsets.UTF_8)) == null
        commands.get("tenant-b:test:alpha".getBytes(StandardCharsets.UTF_8)) != null

        cleanup:
        applicationContext.stop()
    }

    void "test named cache namespace overrides default namespace"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run(
                'redis.port': RedisContainerUtils.getRedisPort(),
                'redis.cache.namespace': 'tenant-a',
                'redis.caches.test.enabled': 'true',
                'redis.caches.test.namespace': 'tenant-b'
        )
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        def commands = ((StatefulRedisConnection<byte[], byte[]>) redisCache.nativeCache).sync()

        when:
        redisCache.put("alpha", "one")

        then:
        commands.get("tenant-a:test:alpha".getBytes(StandardCharsets.UTF_8)) == null
        commands.get("tenant-b:test:alpha".getBytes(StandardCharsets.UTF_8)) != null

        cleanup:
        applicationContext.stop()
    }

    void "test bulk read write and invalidate with redis sync cache"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        redisCache.put("deleteme", "should get deleted")
        redisCache.putAll([
                "three": 3,
                "test" : new Foo(name: "test"),
                "four" : "four",
                "two"  : new Foo(name: "two"),
                "test-list": [new Foo(name: "abc")] as List<Foo>,
                "deleteme": null,
        ])
        Map<String, Object> result = redisCache.getAll(["four", "two", "test", "missing", "test-list", "three", "deleteme"])

        then:
        result.keySet().toList() == ["four", "two", "test", "missing", "test-list", "three", "deleteme"]
        result.get("four") == "four"
        result.get("two").name == "two"
        result.get("test").name == "test"
        result.get("missing") == null
        result.get("test-list").get(0).name == "abc"
        result.get("three") == 3
        result.get("deleteme") == null
        !redisCache.get("deleteme", Object).isPresent()

        when:
        Map<String, Foo> typed = redisCache.getAll(["two", "test"], Argument.of(Foo))

        then:
        typed.keySet().toList() == ["two", "test"]
        typed.get("two") == new Foo(name: "two")
        typed.get("test") == new Foo(name: "test")

        when:
        redisCache.invalidateAllKeys(["test", "two", "three", "four"])

        then:
        !redisCache.get("test", Foo).isPresent()
        !redisCache.get("two", Foo).isPresent()
        !redisCache.get("three", Integer).isPresent()
        !redisCache.get("four", String).isPresent()
        redisCache.get("test-list", Argument.listOf(Foo)).isPresent()
        !redisCache.get("deleteme", Object).isPresent()

        cleanup:
        applicationContext.stop()
    }

    void "test invalidateAll with redis async cache that is already empty"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        redisCache.async().invalidateAll().join()

        then:
        noExceptionThrown()

        cleanup:
        applicationContext.stop()
    }

    void "test invalidateAll with redis async cache with single key"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        RedisCacheConfiguration config = applicationContext.getBean(RedisCacheConfiguration, Qualifiers.byName("test"))

        then:
        redisCache != null
        redisCache.async().getNativeCache() instanceof StatefulRedisConnection
        config.invalidateScanCount.get() == 2L

        when:
        redisCache.put("first", new Foo(name: "first"))

        then:
        redisCache.get("first", Foo).isPresent()

        when:
        redisCache.async().invalidateAll().join()

        then:
        !redisCache.get("first", Foo).isPresent()

        cleanup:
        applicationContext.stop()
    }

    void "test invalidateAll with redis async cache with many keys"() {
        setup:
        ApplicationContext applicationContext = createApplicationContext()

        when:
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        RedisCacheConfiguration config = applicationContext.getBean(RedisCacheConfiguration, Qualifiers.byName("test"))

        then:
        redisCache != null
        redisCache.async().getNativeCache() instanceof StatefulRedisConnection
        config.invalidateScanCount.get() == 2L

        when:
        for( var i = 0; i < 100; i++) {
            redisCache.put(i.toString(), new Foo(name: "$i"))
        }

        then:
        for( var i = 0; i < 100; i++) {
            redisCache.get(i.toString(), Foo).isPresent()
        }

        when:
        redisCache.async().invalidateAll().join()

        then:
        for( var i = 0; i < 100; i++) {
            !redisCache.get(i.toString(), Foo).isPresent()
        }

        cleanup:
        applicationContext.stop()
    }

    @Requires({jvm.javaVersion.startsWith("1.8")}) // Because of the reflection run only on Java 8
    void "test exceptions"() {
        setup:
            ApplicationContext applicationContext = createApplicationContext()

            def redisStringAsyncCommands = Mock(RedisStringAsyncCommands.class)
            RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))

            Field field = RedisCache.getDeclaredField("redisStringAsyncCommands")
            field.setAccessible(true)

            Field modifiersField = Field.class.getDeclaredField("modifiers")
            modifiersField.setAccessible(true)
            modifiersField.setInt(field, field.getModifiers() & ~Modifier.FINAL)

            field.set(redisCache, redisStringAsyncCommands)

            def result = new AsyncCommand(Mock(RedisCommand))
            redisStringAsyncCommands.get(_) >> result
            result.completeExceptionally(new RuntimeException("XYZ"))
        when:
            def op = redisCache.async().get("two", Foo.class)
        then:
            op.isCompletedExceptionally()
        when:
            op.get()
        then:
            def e = thrown(ExecutionException)
            e.cause.message == "XYZ"

        cleanup:
            applicationContext.stop()
    }

    void "outside development mode a cache closes its connection as it is closed"() {
        given:
        ApplicationContext applicationContext = createApplicationContext()
        RedisCache redisCache = applicationContext.getBean(RedisCache, Qualifiers.byName("test"))
        StatefulConnection<byte[], byte[]> connection = redisCache.getNativeCache()

        expect: 'no bean holds the connections of the modules'
        !applicationContext.containsBean(RedisModuleConnections)
        connection.isOpen()

        when:
        redisCache.close()

        then:
        !connection.isOpen()

        cleanup:
        applicationContext.stop()
    }

    @Canonical
    @io.micronaut.serde.annotation.Serdeable
    static class Foo implements Serializable {
        String name
    }
}
