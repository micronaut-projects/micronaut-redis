/*
 * Copyright 2017-2026 original authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.micronaut.redis.dev;

import io.lettuce.core.RedisClient;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
import io.lettuce.core.resource.ClientResources;
import io.micronaut.configuration.lettuce.RedisModuleConnections;
import io.micronaut.configuration.lettuce.cache.RedisCache;
import io.micronaut.context.ApplicationContext;
import io.micronaut.context.BeanWatchNotifier;
import io.micronaut.context.reload.ClassChange;
import io.micronaut.context.reload.ClassChangeEvent;
import io.micronaut.context.reload.ReloadStrategy;
import io.micronaut.core.serialize.ObjectSerializer;
import io.micronaut.dev.tck.ReloadHarness;
import io.micronaut.dev.tck.ReloadTck;
import io.micronaut.inject.BeanDefinition;
import io.micronaut.inject.qualifiers.Qualifiers;
import io.micronaut.redis.testcontainers.Redis;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs an application with a Redis Pub/Sub listener, a listener of its own on the Pub/Sub connection bean of a named
 * server, and a Redis cache through the development runtime, against a Redis server, and restarts it. Development mode
 * keeps the clients, their resources and their connections across the restart, but not the Pub/Sub connection beans,
 * which close with the listeners the stopped generation added to them; the module's own listeners are removed from the
 * connection it kept, so that the next generation receives each message once, and nothing of the stopped generation
 * stays reachable. A change under {@code redis} releases what was kept.
 */
class RedisReloadTest {

    private static final String CHANNEL = "dev-reload";
    private static final String MANUAL_CHANNEL = "dev-reload-manual";

    private static final String LISTENER = """
        package example;

        import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel;
        import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener;
        import io.micronaut.http.MediaType;
        import io.micronaut.http.annotation.Consumes;
        import io.micronaut.messaging.annotation.MessageBody;

        import java.util.List;
        import java.util.concurrent.CopyOnWriteArrayList;

        @RedisListener
        public class Listener {
            private final List<String> received = new CopyOnWriteArrayList<>();

            @Consumes(MediaType.TEXT_PLAIN)
            @MessageChannel("%s")
            void receive(@MessageBody String value) {
                received.add("%s " + value);
            }

            public List<String> received() {
                return received;
            }
        }
        """;

    private static final String MANUAL_LISTENER = """
        package example;

        import io.lettuce.core.pubsub.RedisPubSubAdapter;
        import io.lettuce.core.pubsub.StatefulRedisPubSubConnection;
        import io.micronaut.context.annotation.Context;
        import jakarta.inject.Named;

        import java.util.List;
        import java.util.concurrent.CopyOnWriteArrayList;

        @Context
        public class ManualListener extends RedisPubSubAdapter<String, String> {
            private final List<String> received = new CopyOnWriteArrayList<>();

            ManualListener(@Named("other") StatefulRedisPubSubConnection<String, String> connection) {
                connection.addListener(this);
                connection.sync().subscribe("%s");
            }

            @Override
            public void message(String channel, String message) {
                received.add("%s " + message);
            }

            public List<String> received() {
                return received;
            }
        }
        """;

    private static final String CODEC = """
        package example;

        import io.lettuce.core.codec.RedisCodec;
        import io.lettuce.core.codec.StringCodec;
        import jakarta.inject.Named;
        import jakarta.inject.Singleton;

        import java.nio.ByteBuffer;

        @Singleton
        @Named("other")
        public class OtherCodec implements RedisCodec<String, String> {
            private static final String GENERATION = "%s";

            @Override
            public String decodeKey(ByteBuffer bytes) {
                return StringCodec.UTF8.decodeKey(bytes);
            }

            @Override
            public String decodeValue(ByteBuffer bytes) {
                return StringCodec.UTF8.decodeValue(bytes);
            }

            @Override
            public ByteBuffer encodeKey(String key) {
                return StringCodec.UTF8.encodeKey(key);
            }

            // the values are written with the generation, so that the codec a connection uses shows in Redis
            @Override
            public ByteBuffer encodeValue(String value) {
                return StringCodec.UTF8.encodeValue(GENERATION + ":" + value);
            }
        }
        """;

    /**
     * A resources mutator of the application, which sizes the I/O thread pool of every client, so that the resources a
     * client was built on show whether it was built with it.
     */
    private static final String MUTATOR = """
        package example;

        import io.lettuce.core.resource.ClientResources;
        import io.micronaut.configuration.lettuce.AbstractRedisConfiguration;
        import io.micronaut.configuration.lettuce.ClientResourcesMutator;
        import jakarta.inject.Singleton;

        @Singleton
        public class IoThreadsMutator implements ClientResourcesMutator {
            @Override
            public void mutate(ClientResources.Builder builder, AbstractRedisConfiguration config) {
                builder.ioThreadPoolSize(%d);
            }
        }
        """;

    /**
     * A resources mutator that is no bean, which no client is given, so that adding it keeps the clients.
     */
    private static final String PLAIN_MUTATOR = """
        package example;

        import io.lettuce.core.resource.ClientResources;
        import io.micronaut.configuration.lettuce.AbstractRedisConfiguration;
        import io.micronaut.configuration.lettuce.ClientResourcesMutator;

        public class PlainMutator implements ClientResourcesMutator {
            @Override
            public void mutate(ClientResources.Builder builder, AbstractRedisConfiguration config) {
                builder.ioThreadPoolSize(1);
            }
        }
        """;

    /**
     * Client resources of the application, with the qualifier the test gives them. The resources a client is built on
     * share their event bus, so that it shows whether the client was built on them.
     */
    private static final String RESOURCES = """
        package example;

        import io.lettuce.core.resource.ClientResources;
        import io.lettuce.core.resource.DefaultClientResources;
        import io.micronaut.context.annotation.Bean;
        import io.micronaut.context.annotation.Factory;
        import jakarta.inject.Singleton;

        @Factory
        public class ResourcesFactory {
            @Bean(preDestroy = "shutdown")
            @Singleton
            %s
            ClientResources clientResources() {
                return DefaultClientResources.create();
            }
        }
        """;

    private static final String SERIALIZER_PREFIX = "example.serializer.prefix";

    /**
     * The value serializer of the books cache, which writes the values with the prefix it was created with, so that a
     * change of its behaviour, which the test makes by changing the prefix, shows in Redis once the cache creates it
     * again. Its annotation makes it a bean, or only introspected, which the cache instantiates.
     */
    private static final String SERIALIZER = """
        package example;

        import io.micronaut.core.serialize.ObjectSerializer;

        import java.io.IOException;
        import java.io.InputStream;
        import java.io.OutputStream;
        import java.io.UncheckedIOException;
        import java.nio.charset.StandardCharsets;
        import java.util.Optional;

        @%s
        public class PrefixSerializer implements ObjectSerializer {
            private final String prefix = System.getProperty("%s", "");

            @Override
            public void serialize(Object object, OutputStream outputStream) {
                try {
                    outputStream.write((prefix + object).getBytes(StandardCharsets.UTF_8));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }

            @Override
            public <T> Optional<T> deserialize(InputStream inputStream, Class<T> requiredType) {
                try {
                    String value = new String(inputStream.readAllBytes(), StandardCharsets.UTF_8);
                    return Optional.of(requiredType.cast(value.startsWith(prefix) ? value.substring(prefix.length()) : value));
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        }
        """;
    private static final String INTROSPECTED = "io.micronaut.core.annotation.Introspected";
    private static final String SINGLETON = "jakarta.inject.Singleton";

    /**
     * Configures the books cache with the serializer of the application. A class name in the configuration would name
     * it too, but the reload harness converts it with a class loader that does not see the application.
     */
    private static final String SERIALIZER_CONFIGURER = """
        package example;

        import io.micronaut.configuration.lettuce.cache.RedisCacheConfiguration;
        import io.micronaut.context.event.BeanCreatedEvent;
        import io.micronaut.context.event.BeanCreatedEventListener;
        import io.micronaut.core.serialize.ObjectSerializer;
        import jakarta.inject.Singleton;

        @Singleton
        public class SerializerConfigurer implements BeanCreatedEventListener<RedisCacheConfiguration> {
            @Override
            @SuppressWarnings({"rawtypes", "unchecked"})
            public RedisCacheConfiguration onCreated(BeanCreatedEvent<RedisCacheConfiguration> event) {
                RedisCacheConfiguration configuration = event.getBean();
                if (configuration.getCacheName().equals("books")) {
                    configuration.setValueSerializer((Class) PrefixSerializer.class);
                }
                return configuration;
            }
        }
        """;

    private static RedisClient publisherClient;
    private static StatefulRedisConnection<String, String> publisher;

    @TempDir
    Path project;

    @BeforeAll
    static void connect() {
        publisherClient = RedisClient.create(Redis.getProperties().get("redis.uri"));
        publisher = publisherClient.connect();
    }

    @AfterAll
    static void disconnect() {
        publisher.close();
        publisherClient.shutdown();
    }

    @Test
    void aRestartKeepsTheClientsAndConnectionsAndTheNextGenerationReceivesEachMessageOnce() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.source("example.ManualListener", MANUAL_LISTENER.formatted(MANUAL_CHANNEL, "first"));
            harness.start();
            assertReloadersPresent(harness.context());

            awaitTrue("the first generation subscribes", () -> subscribers(CHANNEL) == 1 && subscribers(MANUAL_CHANNEL) == 1);
            publisher.sync().publish(CHANNEL, "one");
            publisher.sync().publish(MANUAL_CHANNEL, "one");
            awaitTrue("the first generation receives", () -> received(harness.context(), "example.Listener").contains("first one")
                && received(harness.context(), "example.ManualListener").contains("first one"));

            ApplicationContext first = harness.context();
            RedisClient client = first.getBean(RedisClient.class);
            ClientResources resources = client.getResources();
            StatefulRedisConnection<?, ?> connection = first.getBean(StatefulRedisConnection.class);
            RedisClient namedClient = first.getBean(RedisClient.class, Qualifiers.byName("other"));
            StatefulRedisConnection<?, ?> namedConnection = first.getBean(StatefulRedisConnection.class, Qualifiers.byName("other"));
            StatefulRedisPubSubConnection<?, ?> namedPubSubConnection = first.getBean(StatefulRedisPubSubConnection.class, Qualifiers.byName("other"));
            RedisModuleConnections moduleConnections = first.getBean(RedisModuleConnections.class);
            RedisCache cache = first.getBean(RedisCache.class, Qualifiers.byName("books"));
            Object cacheConnection = cache.getNativeCache();
            cache.put("key", "value");
            List<String> firstReceived = received(first, "example.Listener");
            List<String> firstManualReceived = received(first, "example.ManualListener");
            first = null;

            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "second"));
            harness.source("example.ManualListener", MANUAL_LISTENER.formatted(MANUAL_CHANNEL, "second"));
            // a mutator that is no bean is given to no client
            harness.source("example.PlainMutator", PLAIN_MUTATOR);
            harness.reload();
            assertEquals(2, harness.generation());
            ApplicationContext second = harness.context();
            assertReloadersPresent(second);

            // the clients, their resources and their connections are those of the first generation
            for (Object retained : List.of(client, connection, namedClient, namedConnection, moduleConnections)) {
                ReloadTck.assertRetained(harness, retained);
            }
            assertSame(client, second.getBean(RedisClient.class));
            assertSame(resources, second.getBean(RedisClient.class).getResources());
            assertSame(connection, second.getBean(StatefulRedisConnection.class));
            assertSame(namedClient, second.getBean(RedisClient.class, Qualifiers.byName("other")));
            assertSame(namedConnection, second.getBean(StatefulRedisConnection.class, Qualifiers.byName("other")));
            // the Pub/Sub connection bean closed with the listener the first generation added to it
            assertNotSame(namedPubSubConnection, second.getBean(StatefulRedisPubSubConnection.class, Qualifiers.byName("other")));
            assertFalse(namedPubSubConnection.isOpen(), "the Pub/Sub connection of the stopped generation is closed");
            namedPubSubConnection = null;
            assertTrue(connection.isOpen());

            // the cache is created again, from the serializers of the new generation, on the same connection
            RedisCache secondCache = second.getBean(RedisCache.class, Qualifiers.byName("books"));
            assertNotSame(cache, secondCache);
            assertSame(cacheConnection, secondCache.getNativeCache());
            assertEquals("value", secondCache.get("key", String.class).orElse(null));
            cache = null;
            secondCache = null;

            // the subscriptions of the first generation went with its listeners: each channel has one subscriber
            awaitTrue("the second generation subscribes", () -> subscribers(CHANNEL) == 1 && subscribers(MANUAL_CHANNEL) == 1);
            publisher.sync().publish(CHANNEL, "two");
            publisher.sync().publish(MANUAL_CHANNEL, "two");
            awaitTrue("the second generation receives", () -> received(harness.context(), "example.Listener").contains("second two")
                && received(harness.context(), "example.ManualListener").contains("second two"));
            // a message received twice would have arrived with the first copy
            Thread.sleep(500);
            assertEquals(List.of("second two"), received(harness.context(), "example.Listener"));
            assertEquals(List.of("second two"), received(harness.context(), "example.ManualListener"));
            assertEquals(List.of("first one"), firstReceived, "the retired listener received nothing more");
            assertEquals(List.of("first one"), firstManualReceived, "the retired listener of the connection received nothing more");
            second = null;

            // neither the listeners of the first generation, removed from the connections, nor what development mode
            // kept, keep it reachable
            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    @Test
    void aChangeUnderTheRedisPrefixReleasesTheClientsAndTheirResources() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.start();
            awaitTrue("the first generation subscribes", () -> subscribers(CHANNEL) == 1);
            RedisClient first = harness.context().getBean(RedisClient.class);
            StatefulRedisConnection<?, ?> firstConnection = harness.context().getBean(StatefulRedisConnection.class);
            ClientResources[] firstResources = {first.getResources()};

            // the configuration changes, together with a class, so the application restarts
            StringBuilder changed = new StringBuilder();
            configuration().forEach((key, value) -> changed.append(key).append('=').append(value).append('\n'));
            changed.append("redis.timeout=17s\n");
            harness.resource("application.properties", changed.toString());
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "second"));
            harness.reload();
            assertEquals(2, harness.generation());

            RedisClient second = harness.context().getBean(RedisClient.class);
            assertNotSame(first, second);
            assertNotSame(firstConnection, harness.context().getBean(StatefulRedisConnection.class));
            assertFalse(firstConnection.isOpen(), "the released connection is closed");
            // the client shut down the resources it was built on with itself
            awaitTrue("the released resources shut down", () -> firstResources[0].eventExecutorGroup().isTerminated());
            assertEquals(Duration.ofSeconds(17), harness.context().getBean(StatefulRedisConnection.class).getTimeout());
            first = null;
            firstConnection = null;
            firstResources[0] = null;

            awaitTrue("the second generation subscribes", () -> subscribers(CHANNEL) == 1);
            publisher.sync().publish(CHANNEL, "two");
            awaitTrue("the second generation receives on its connection", () -> received(harness.context(), "example.Listener").equals(List.of("second two")));
            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    @Test
    void aListenerChangedInPlaceIsRegisteredAgainOnTheSameConnection() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.start();
            awaitTrue("the listener subscribes", () -> subscribers(CHANNEL) == 1);
            Object listener = listener(harness.context());
            RedisCache cache = harness.context().getBean(RedisCache.class, Qualifiers.byName("books"));

            changedInPlace(harness, "example.Listener");

            assertEquals(1, harness.generation(), "the application did not restart");
            assertNotSame(listener, listener(harness.context()), "the listener bean is recreated");
            assertSame(cache, harness.context().getBean(RedisCache.class, Qualifiers.byName("books")), "a listener change leaves the caches");
            awaitTrue("the listener subscribes again", () -> subscribers(CHANNEL) == 1);
            publisher.sync().publish(CHANNEL, "two");
            awaitTrue("the recreated listener receives", () -> received(harness.context(), "example.Listener").contains("first two"));
            // a registration left by the previous processor would deliver it a second time
            Thread.sleep(500);
            assertEquals(List.of("first two"), received(harness.context(), "example.Listener"));
            assertEquals(List.of(), received(listener), "the replaced listener received nothing more");
        }
    }

    @Test
    void aSerializerChangedInPlaceRecreatesTheCachesAndARetiredClassloaderRegistersTheListenersAgain() throws Exception {
        serializerChangedInPlace(INTROSPECTED);
    }

    @Test
    void aSingletonSerializerChangedInPlaceIsCreatedAgainForTheRecreatedCaches() throws Exception {
        // the cache would be given the singleton created before the change again
        serializerChangedInPlace(SINGLETON);
    }

    private void serializerChangedInPlace(String annotation) throws Exception {
        System.setProperty(SERIALIZER_PREFIX, "first:");
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.source("example.PrefixSerializer", SERIALIZER.formatted(annotation, SERIALIZER_PREFIX));
            harness.source("example.SerializerConfigurer", SERIALIZER_CONFIGURER);
            harness.start();
            awaitTrue("the listener subscribes", () -> subscribers(CHANNEL) == 1);
            RedisCache cache = harness.context().getBean(RedisCache.class, Qualifiers.byName("books"));
            Object cacheConnection = cache.getNativeCache();
            Object listener = listener(harness.context());
            cache.put("serialized", "value");
            assertEquals("first:value", stored("serialized"), "the cache writes with the configured serializer");

            // a class the context cannot load, and that defined no bean, changes nothing
            changedInPlace(harness, "example.Removed");
            assertSame(cache, harness.context().getBean(RedisCache.class, Qualifiers.byName("books")));
            assertSame(listener, listener(harness.context()));

            // the serializer changes in place: the caches are created again, with its new behaviour, on the same
            // connection
            System.setProperty(SERIALIZER_PREFIX, "second:");
            changedInPlace(harness, "example.PrefixSerializer");
            RedisCache recreated = harness.context().getBean(RedisCache.class, Qualifiers.byName("books"));
            assertNotSame(cache, recreated);
            assertSame(cacheConnection, recreated.getNativeCache());
            recreated.put("serialized", "value");
            assertEquals("second:value", stored("serialized"), "the recreated cache writes with the changed serializer");
            assertEquals("value", recreated.get("serialized", String.class).orElse(null));
            assertSame(listener, listener(harness.context()), "a serializer change leaves the listeners");
            cache = null;

            // the definitions of the serializers change: the caches are created again
            definitionsChanged(harness, ObjectSerializer.class);
            RedisCache again = harness.context().getBean(RedisCache.class, Qualifiers.byName("books"));
            assertNotSame(recreated, again);
            recreated = null;

            // the definitions of the listeners change: the listeners are registered again
            definitionsChanged(harness, type(harness.context(), "example.Listener"));
            Object registeredAgain = listener(harness.context());
            assertNotSame(listener, registeredAgain, "the listener bean is recreated");
            assertSame(again, harness.context().getBean(RedisCache.class, Qualifiers.byName("books")), "a listener change leaves the caches");

            // a classloader is retired: every cache and the listener processor are created again
            ApplicationContext context = harness.context();
            Object processor = processor(context);
            try (URLClassLoader retired = new URLClassLoader(new URL[0], null)) {
                context.publishEvent(new ClassChangeEvent(RedisReloadTest.class, Set.of(retired), context.getClassLoader(),
                    List.of(), ReloadStrategy.RELOAD));
            }
            context = null;
            assertEquals(1, harness.generation(), "the application did not restart");
            assertNotSame(again, harness.context().getBean(RedisCache.class, Qualifiers.byName("books")));
            assertNotSame(processor, processor(harness.context()), "the listener processor is created again");
            again = null;
            processor = null;

            awaitTrue("the listener subscribes again", () -> subscribers(CHANNEL) == 1);
            publisher.sync().publish(CHANNEL, "two");
            awaitTrue("the listener receives", () -> received(harness.context(), "example.Listener").contains("first two"));
            // a registration left by a previous processor would deliver it a second time
            Thread.sleep(500);
            assertEquals(List.of("first two"), received(harness.context(), "example.Listener"));
            listener = null;
            registeredAgain = null;
        } finally {
            System.clearProperty(SERIALIZER_PREFIX);
        }
    }

    @Test
    void aNamedConnectionWithACodecOfTheApplicationIsClosedAndOpenedAgainWithTheNewCodec() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.source("example.OtherCodec", CODEC.formatted("first"));
            harness.start();
            StatefulRedisConnection<String, String> first = namedConnection(harness.context());
            first.sync().set("codec", "value");
            assertEquals("first:value", publisher.sync().get("codec"), "the connection writes with the codec of the application");
            RedisClient namedClient = harness.context().getBean(RedisClient.class, Qualifiers.byName("other"));

            harness.source("example.OtherCodec", CODEC.formatted("second"));
            harness.reload();
            assertEquals(2, harness.generation());

            // the connection held the codec of the stopped generation: it closed with it, and the next one is opened
            // with the codec of the new generation, on the client that was kept
            StatefulRedisConnection<String, String> second = namedConnection(harness.context());
            assertNotSame(first, second);
            assertFalse(first.isOpen(), "the connection with the codec of the stopped generation is closed");
            assertSame(namedClient, harness.context().getBean(RedisClient.class, Qualifiers.byName("other")));
            second.sync().set("codec", "value");
            assertEquals("second:value", publisher.sync().get("codec"), "the new connection writes with the new codec");
            first = null;
            second = null;
            namedClient = null;

            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    @Test
    void aCodecTheRestartAddsClosesTheNamedConnectionThatHadNoneAndOpensItWithTheCodec() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.start();
            StatefulRedisConnection<String, String> first = namedConnection(harness.context());
            first.sync().set("added-codec", "value");
            assertEquals("value", publisher.sync().get("added-codec"), "the connection writes with the default codec");
            RedisClient namedClient = harness.context().getBean(RedisClient.class, Qualifiers.byName("other"));

            // nothing the connection received changes: the codec of its name is added
            harness.source("example.OtherCodec", CODEC.formatted("second"));
            harness.reload();
            assertEquals(2, harness.generation());

            StatefulRedisConnection<String, String> second = namedConnection(harness.context());
            assertNotSame(first, second);
            assertFalse(first.isOpen(), "the connection opened without the codec is closed");
            assertSame(namedClient, harness.context().getBean(RedisClient.class, Qualifiers.byName("other")), "the client is kept");
            second.sync().set("added-codec", "value");
            assertEquals("second:value", publisher.sync().get("added-codec"), "the new connection writes with the added codec");
            first = null;
            second = null;
            namedClient = null;

            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    @Test
    void aResourcesMutatorTheRestartAddsReleasesTheClientsWhichAreBuiltWithIt() throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.start();
            ApplicationContext first = harness.context();
            RedisClient client = first.getBean(RedisClient.class);
            RedisClient namedClient = first.getBean(RedisClient.class, Qualifiers.byName("other"));
            StatefulRedisConnection<?, ?> connection = first.getBean(StatefulRedisConnection.class);
            int ioThreads = client.getResources().ioThreadPoolSize();
            first.getBean(RedisCache.class, Qualifiers.byName("books")).put("mutated", "value");
            first = null;

            // nothing the clients received changes: a mutator is added
            harness.source("example.IoThreadsMutator", MUTATOR.formatted(ioThreads + 1));
            harness.reload();
            assertEquals(2, harness.generation());

            ApplicationContext second = harness.context();
            RedisClient secondClient = second.getBean(RedisClient.class);
            assertNotSame(client, secondClient);
            assertNotSame(namedClient, second.getBean(RedisClient.class, Qualifiers.byName("other")));
            assertEquals(ioThreads + 1, secondClient.getResources().ioThreadPoolSize(), "the client is built with the added mutator");
            assertEquals(ioThreads + 1, second.getBean(RedisClient.class, Qualifiers.byName("other")).getResources().ioThreadPoolSize());
            assertFalse(connection.isOpen(), "the connection of the released client is closed");
            // the cache is on a connection of the new client
            assertEquals("value", second.getBean(RedisCache.class, Qualifiers.byName("books")).get("mutated", String.class).orElse(null));
            client = null;
            namedClient = null;
            connection = null;
            secondClient = null;
            second = null;

            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    @Test
    void primaryClientResourcesTheRestartAddsReleaseTheClientWhichIsBuiltOnThem() throws Exception {
        clientResourcesAdded("@io.micronaut.context.annotation.Primary", null);
    }

    @Test
    void namedClientResourcesTheRestartAddsReleaseTheClientOfTheirNameWhichIsBuiltOnThem() throws Exception {
        clientResourcesAdded("@jakarta.inject.Named(\"other\")", "other");
    }

    /**
     * Nothing the client received changes: client resources it would be built on are added.
     *
     * @param qualifier The qualifier of the added resources
     * @param name The name of the client built on them, null for the default client
     */
    private void clientResourcesAdded(String qualifier, String name) throws Exception {
        try (ReloadHarness harness = ReloadHarness.inDirectory(project)) {
            properties(harness);
            harness.source("example.Listener", LISTENER.formatted(CHANNEL, "first"));
            harness.start();
            RedisClient client = client(harness.context(), name);

            harness.source("example.ResourcesFactory", RESOURCES.formatted(qualifier));
            harness.reload();
            assertEquals(2, harness.generation());

            ApplicationContext second = harness.context();
            RedisClient secondClient = client(second, name);
            ClientResources added = name == null ? second.getBean(ClientResources.class)
                : second.getBean(ClientResources.class, Qualifiers.byName(name));
            assertNotSame(client, secondClient);
            assertSame(added.eventBus(), secondClient.getResources().eventBus(), "the client is built on the added resources");
            client = null;
            secondClient = null;
            added = null;
            second = null;

            ReloadTck.assertRetiredGenerationsCollected(harness);
        }
    }

    private static RedisClient client(ApplicationContext context, String name) {
        return name == null ? context.getBean(RedisClient.class) : context.getBean(RedisClient.class, Qualifiers.byName(name));
    }

    @SuppressWarnings("unchecked")
    private static StatefulRedisConnection<String, String> namedConnection(ApplicationContext context) {
        return context.getBean(StatefulRedisConnection.class, Qualifiers.byName("other"));
    }

    private static Object processor(ApplicationContext context) {
        return context.getBean(type(context, "io.micronaut.configuration.lettuce.pubsub.processor.RedisListenerMethodProcessor"));
    }

    /**
     * What Redis holds under the only key that ends with the given cache key, as the cache wrote it.
     */
    private static String stored(String cacheKey) {
        List<String> keys = publisher.sync().keys("*" + cacheKey);
        assertEquals(1, keys.size(), "the keys of " + cacheKey + ": " + keys);
        return publisher.sync().get(keys.get(0));
    }

    /**
     * Tells the running generation that the definitions of a type were replaced, as the development runtime does
     * when it swaps the definitions.
     */
    private static void definitionsChanged(ReloadHarness harness, Class<?> type) {
        ApplicationContext context = harness.context();
        List<BeanDefinition<?>> definitions = new ArrayList<>(context.getBeanDefinitions(type));
        ((BeanWatchNotifier) context).notifyDefinitionChange(definitions, definitions);
    }

    private static Map<String, String> configuration() {
        String uri = Redis.getProperties().get("redis.uri");
        return Map.of(
            "redis.uri", uri,
            "redis.servers.other.uri", uri,
            "redis.caches.books.expire-after-write", "1h"
        );
    }

    private static void properties(ReloadHarness harness) {
        configuration().forEach(harness::property);
    }

    private static long subscribers(String channel) {
        Map<String, Long> counts = publisher.sync().pubsubNumsub(channel);
        Long count = counts.get(channel);
        return count == null ? 0 : count;
    }

    private static void awaitTrue(String what, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting until " + what);
            }
            Thread.sleep(100);
        }
    }

    /**
     * Tells the running generation that a class was redefined in place, as the development runtime does after it
     * redefined the class. The context is not kept: a reference to it would keep the generation reachable.
     */
    private static void changedInPlace(ReloadHarness harness, String className) {
        ApplicationContext context = harness.context();
        context.publishEvent(new ClassChangeEvent(RedisReloadTest.class, Set.of(), context.getClassLoader(),
            List.of(new ClassChange(className, ClassChange.Kind.MODIFIED)), ReloadStrategy.RELOAD));
    }

    private static Object listener(ApplicationContext context) {
        return context.getBean(type(context, "example.Listener"));
    }

    private static void assertReloadersPresent(ApplicationContext context) {
        // the bean that follows the changes exists in development mode only
        String reloader = "io.micronaut.configuration.lettuce.DevelopmentRedisReloader";
        assertTrue(context.containsBean(type(context, reloader)), reloader);
    }

    private static List<String> received(ApplicationContext context, String className) {
        return received(context.getBean(type(context, className)));
    }

    @SuppressWarnings("unchecked")
    private static List<String> received(Object bean) {
        try {
            return (List<String>) bean.getClass().getMethod("received").invoke(bean);
        } catch (ReflectiveOperationException e) {
            throw new AssertionError("Cannot read what " + bean + " received", e);
        }
    }

    private static Class<?> type(ApplicationContext context, String className) {
        try {
            return Class.forName(className, true, context.getClassLoader());
        } catch (ClassNotFoundException e) {
            throw new AssertionError(className + " is not in the application", e);
        }
    }
}
