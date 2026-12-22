/*
 * Copyright 2017-2021 original authors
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
package io.micronaut.configuration.lettuce.cache;

import io.lettuce.core.KeyValue;
import io.lettuce.core.ScanArgs;
import io.lettuce.core.ScanCursor;
import io.lettuce.core.ScanIterator;
import io.lettuce.core.api.StatefulConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisKeyAsyncCommands;
import io.lettuce.core.api.async.RedisStringAsyncCommands;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.api.sync.RedisKeyCommands;
import io.lettuce.core.api.sync.RedisStringCommands;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.micronaut.cache.SyncCache;
import io.micronaut.cache.serialize.DefaultStringKeySerializer;
import io.micronaut.configuration.lettuce.cache.expiration.ConstantExpirationAfterWritePolicy;
import io.micronaut.configuration.lettuce.cache.expiration.ExpirationAfterWritePolicy;
import io.micronaut.context.BeanLocator;
import io.micronaut.context.exceptions.ConfigurationException;
import io.micronaut.context.exceptions.NonUniqueBeanException;
import io.micronaut.core.convert.ConversionService;
import io.micronaut.core.serialize.ObjectSerializer;
import io.micronaut.core.serialize.exceptions.SerializationException;
import io.micronaut.core.type.Argument;
import io.micronaut.core.util.StringUtils;
import io.micronaut.retry.RetryOperations;
import io.micronaut.retry.RetryOperationsFactory;
import io.micronaut.retry.RetryPolicy;
import org.jspecify.annotations.NonNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * An abstract class implementing SyncCache for the redis.
 *
 * @author Graeme Rocher, Kovalov Illia
 * @param <C> – The native cache implementation
 * @since 5.3.0
 */
public abstract class AbstractRedisCache<C> implements SyncCache<C>, AutoCloseable {

    public static final String INVALID_REDIS_CONNECTION_MESSAGE = "Invalid Redis connection";

    private static final Logger LOG = LoggerFactory.getLogger(AbstractRedisCache.class);

    protected final ObjectSerializer keySerializer;
    protected final ObjectSerializer valueSerializer;
    protected final RedisCacheConfiguration redisCacheConfiguration;
    protected final ExpirationAfterWritePolicy expireAfterWritePolicy;
    protected final Long expireAfterAccess;
    protected final Long invalidateScanCount;
    protected final String keyPrefix;
    private final RetryOperations readRetryOperations;
    private final RetryOperations insertRetryOperations;

    protected AbstractRedisCache(
            DefaultRedisCacheConfiguration defaultRedisCacheConfiguration,
            RedisCacheConfiguration redisCacheConfiguration,
            ConversionService conversionService,
            BeanLocator beanLocator
    ) {
        if (redisCacheConfiguration == null) {
            throw new IllegalArgumentException("Redis cache configuration cannot be null");
        }

        this.redisCacheConfiguration = redisCacheConfiguration;
        this.expireAfterWritePolicy = configureExpirationAfterWritePolicy(redisCacheConfiguration, beanLocator);
        this.keyPrefix = resolveKeyPrefix(defaultRedisCacheConfiguration, redisCacheConfiguration);


        this.keySerializer = resolveSerializer(redisCacheConfiguration.getKeySerializer(), beanLocator, "key-serializer")
                .or(() -> resolveSerializer(defaultRedisCacheConfiguration.getKeySerializer(), beanLocator, "key-serializer"))
                .orElseGet(() -> newDefaultKeySerializer(redisCacheConfiguration, conversionService));

        this.valueSerializer = resolveSerializer(redisCacheConfiguration.getValueSerializer(), beanLocator, "value-serializer")
                .or(() -> resolveSerializer(defaultRedisCacheConfiguration.getValueSerializer(), beanLocator, "value-serializer"))
                .orElseGet(() -> findDefaultValueSerializer(beanLocator, keySerializer));

        this.expireAfterAccess = redisCacheConfiguration
                .getExpireAfterAccess()
                .map(Duration::toMillis)
                .orElse(defaultRedisCacheConfiguration.getExpireAfterAccess().map(Duration::toMillis).orElse(null));

        this.invalidateScanCount = redisCacheConfiguration.getInvalidateScanCount().orElse(100L);
        int readRetries = redisCacheConfiguration.getReadRetries().orElse(defaultRedisCacheConfiguration.getReadRetries().orElse(0));
        int insertRetries = redisCacheConfiguration.getInsertRetries().orElse(defaultRedisCacheConfiguration.getInsertRetries().orElse(0));
        RetryOperationsFactory retryOperationsFactory = readRetries > 0 || insertRetries > 0
                ? beanLocator.findOrInstantiateBean(RetryOperationsFactory.class)
                    .orElseThrow(() -> new ConfigurationException("Redis cache retry configuration requires Micronaut Retry support"))
                : null;
        this.readRetryOperations = newRetryOperations(readRetries, retryOperationsFactory);
        this.insertRetryOperations = newRetryOperations(insertRetries, retryOperationsFactory);
    }

    @Override
    public <T> Optional<T> get(Object key, Argument<T> requiredType) {
        byte[] serializedKey = serializeKey(key);
        return getValue(requiredType, serializedKey);
    }

    @Override
    public void put(Object key, Object value) {
        byte[] serializedKey = serializeKey(key);
        putValue(serializedKey, value);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> Optional<T> putIfAbsent(Object key, T value) {
        if (value == null) {
            return Optional.empty();
        }

        byte[] serializedKey = serializeKey(key);
        Optional<T> existing = getValue(Argument.of((Class<T>) value.getClass()), serializedKey);
        if (!existing.isPresent()) {
            putValue(serializedKey, value);
            return Optional.empty();
        } else {
            return existing;
        }
    }

    /**
     * @param key
     * @param requiredType
     * @param supplier
     * @param commands
     * @param <T> concrete type
     * @return value from the cache
     */
    protected <T> T get(byte[] key, Argument<T> requiredType, Supplier<T> supplier, RedisStringCommands<byte[], byte[]> commands) {
        byte[] data = commands.get(key);
        if (data != null) {
            Optional<T> deserialized = deserializeValue(data, requiredType);
            if (deserialized.isPresent()) {
                return deserialized.get();
            }
        }

        T value = supplier.get();
        putValue(key, value);
        return value;
    }

    /**
     * @param connection
     * @return RedisStringAsyncCommands
     */
    protected RedisStringAsyncCommands<byte[], byte[]> getRedisStringAsyncCommands(StatefulConnection<byte[], byte[]> connection) {
        RedisStringAsyncCommands<byte[], byte[]> commands;
        if (connection instanceof StatefulRedisConnection) {
            commands = ((StatefulRedisConnection<byte[], byte[]>) connection).async();
        } else if (connection instanceof StatefulRedisClusterConnection) {
            commands = ((StatefulRedisClusterConnection<byte[], byte[]>) connection).async();
        } else {
            throw new ConfigurationException(INVALID_REDIS_CONNECTION_MESSAGE);
        }
        return commands;
    }

    /**
     * @param connection
     * @return RedisKeyAsyncCommands
     */
    protected RedisKeyAsyncCommands<byte[], byte[]> getRedisKeyAsyncCommands(StatefulConnection<byte[], byte[]> connection) {
        RedisKeyAsyncCommands<byte[], byte[]> commands;
        if (connection instanceof StatefulRedisConnection) {
            commands = ((StatefulRedisConnection<byte[], byte[]>) connection).async();
        } else if (connection instanceof StatefulRedisClusterConnection) {
            commands = ((StatefulRedisClusterConnection<byte[], byte[]>) connection).async();
        } else {
            throw new ConfigurationException(INVALID_REDIS_CONNECTION_MESSAGE);
        }
        return commands;
    }

    /**
     * @param connection
     * @return RedisStringCommands
     */
    protected RedisStringCommands<byte[], byte[]> getRedisStringCommands(StatefulConnection<byte[], byte[]> connection) {
        RedisStringCommands<byte[], byte[]> commands;
        if (connection instanceof StatefulRedisConnection) {
            commands = ((StatefulRedisConnection<byte[], byte[]>) connection).sync();
        } else if (connection instanceof StatefulRedisClusterConnection) {
            commands = ((StatefulRedisClusterConnection<byte[], byte[]>) connection).sync();
        } else {
            throw new ConfigurationException(INVALID_REDIS_CONNECTION_MESSAGE);
        }
        return commands;
    }

    /**
     * @param connection
     * @return RedisKeyCommands
     */
    protected RedisKeyCommands<byte[], byte[]> getRedisKeyCommands(StatefulConnection<byte[], byte[]> connection) {
        RedisKeyCommands<byte[], byte[]> commands;
        if (connection instanceof StatefulRedisConnection) {
            commands = ((StatefulRedisConnection<byte[], byte[]>) connection).sync();
        } else if (connection instanceof StatefulRedisClusterConnection) {
            commands = ((StatefulRedisClusterConnection<byte[], byte[]>) connection).sync();
        } else {
            throw new ConfigurationException(INVALID_REDIS_CONNECTION_MESSAGE);
        }
        return commands;
    }

    /**
     * Collect the keys matching the given pattern for the current connection.
     *
     * @param connection The connection
     * @param redisKeyCommands The redis key commands
     * @param pattern The pattern to match
     * @return A list of matching keys
     */
    protected List<byte[]> allKeys(StatefulConnection<byte[], byte[]> connection,
                                   RedisKeyCommands<byte[], byte[]> redisKeyCommands,
                                   byte[] pattern) {
        if (connection instanceof StatefulRedisClusterConnection<byte[], byte[]> clusterConnection) {
            return clusterConnection.sync().upstream().asMap().values().stream()
                    .map(commands -> allKeys((RedisCommands<byte[], byte[]>) commands, pattern))
                    .flatMap(List::stream)
                    .collect(Collectors.toList());
        }
        return allKeys(redisKeyCommands, pattern);
    }

    /**
     * Collect the keys matching the given pattern for the current connection.
     *
     * @param connection The connection
     * @param redisKeyCommands The redis key commands
     * @param pattern The pattern to match
     * @return A stage that completes with the matching keys
     */
    protected CompletionStage<List<byte[]>> allKeys(StatefulConnection<byte[], byte[]> connection,
                                                    RedisKeyAsyncCommands<byte[], byte[]> redisKeyCommands,
                                                    byte[] pattern) {
        if (connection instanceof StatefulRedisClusterConnection<byte[], byte[]> clusterConnection) {
            ScanArgs args = newScanArgs(pattern);
            List<CompletableFuture<List<byte[]>>> futures = clusterConnection.async().upstream().asMap().values().stream()
                    .map(commands -> allKeys((RedisAsyncCommands<byte[], byte[]>) commands, ScanCursor.INITIAL, args).toCompletableFuture())
                    .collect(Collectors.toList());
            return combineKeyFutures(futures);
        }
        return allKeys(redisKeyCommands, ScanCursor.INITIAL, newScanArgs(pattern));
    }

    /**
     * Collect the keys matching the given pattern using the provided sync commands.
     *
     * @param redisKeyCommands The redis key commands
     * @param pattern The pattern to match
     * @return A list of matching keys
     */
    protected List<byte[]> allKeys(RedisKeyCommands<byte[], byte[]> redisKeyCommands, byte[] pattern) {
        ScanIterator<byte[]> scanIterator = ScanIterator.scan(redisKeyCommands, newScanArgs(pattern));
        return scanIterator.stream().collect(Collectors.toList());
    }

    /**
     * Collect the keys matching the given pattern using the provided async commands.
     *
     * @param redisKeyCommands The redis key commands
     * @param initialCursor The initial cursor
     * @param args The scan arguments
     * @return A stage that completes with the matching keys
     */
    protected CompletionStage<List<byte[]>> allKeys(RedisKeyAsyncCommands<byte[], byte[]> redisKeyCommands,
                                                    ScanCursor initialCursor,
                                                    ScanArgs args) {
        if (initialCursor.isFinished()) {
            return CompletableFuture.completedFuture(new LinkedList<>());
        }

        return redisKeyCommands.scan(initialCursor, args).thenCompose(nextCursor -> {
            List<byte[]> keysToDelete = nextCursor.getKeys();
            return allKeys(redisKeyCommands, nextCursor, args).thenApply(existingKeys -> {
                existingKeys.addAll(keysToDelete);
                return existingKeys;
            });
        });
    }

    private CompletableFuture<List<byte[]>> combineKeyFutures(List<CompletableFuture<List<byte[]>>> futures) {
        if (futures.isEmpty()) {
            return CompletableFuture.completedFuture(new LinkedList<>());
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(ignore -> futures.stream()
                        .map(CompletableFuture::join)
                        .flatMap(List::stream)
                        .collect(Collectors.toList()));
    }

    private ScanArgs newScanArgs(byte[] pattern) {
        return ScanArgs.Builder.limit(invalidateScanCount).match(pattern);
    }

    /**
     * @param requiredType
     * @param serializedKey
     * @param <T> concrete type
     * @return An Optional Value
     */
    protected abstract <T> Optional<T> getValue(Argument<T> requiredType, byte[] serializedKey);

    /**
     * @param serializedKey
     * @param value
     * @param <T> concrete type
     */
    protected abstract <T> void putValue(byte[] serializedKey, T value);

    /**
     * @param serializedKey
     * @param serialized
     * @param policy
     * @param redisStringCommands
     * @param redisKeyCommands
     * @param value
     * @param <T> concrete type
     */
    protected <T> void putValue(byte[] serializedKey, Optional<byte[]> serialized, ExpirationAfterWritePolicy policy, RedisStringCommands<byte[], byte[]> redisStringCommands, RedisKeyCommands<byte[], byte[]> redisKeyCommands, T value) {
        if (serialized.isPresent()) {
            byte[] bytes = serialized.get();
            if (policy != null) {
                redisStringCommands.psetex(serializedKey, expireAfterWritePolicy.getExpirationAfterWrite(value), bytes);
            } else {
                redisStringCommands.set(serializedKey, bytes);
            }
        } else {
            redisKeyCommands.del(serializedKey);
        }
    }

    /**
     * Resolve the values for the given keys and convert them to the required type.
     *
     * @param keys               The cache keys
     * @param requiredType       The required type
     * @param redisStringCommands The redis string commands
     * @param redisKeyCommands   The redis key commands
     * @param <K>                The type of the unserialized key
     * @param <T>                The concrete type
     * @return An ordered map containing all requested keys in the original order
     */
    protected <K, T> Map<K, T> getValues(
        @NonNull Collection<K> keys,
        @NonNull Argument<T> requiredType,
        RedisStringCommands<byte[], byte[]> redisStringCommands,
        RedisKeyCommands<byte[], byte[]> redisKeyCommands
    ) {
        if (keys.isEmpty()) {
            return new LinkedHashMap<>();
        }

        List<K> orderedKeys = new ArrayList<>(keys.size());
        byte[][] serializedKeys = new byte[keys.size()][];
        int index = 0;
        for (K key : keys) {
            orderedKeys.add(key);
            serializedKeys[index++] = serializeKey(key);
        }

        List<KeyValue<byte[], byte[]>> values = redisStringCommands.mget(serializedKeys);
        Map<K, T> resolved = new LinkedHashMap<>(orderedKeys.size());
        for (int i = 0; i < orderedKeys.size(); i++) {
            K key = orderedKeys.get(i);
            KeyValue<byte[], byte[]> value = values.get(i);
            if (value != null && value.hasValue()) {
                Optional<T> deserialized = deserializeValue(value.getValue(), requiredType);
                if (deserialized.isPresent()) {
                    resolved.put(key, deserialized.get());
                    if (expireAfterAccess != null) {
                        redisKeyCommands.pexpire(serializedKeys[i], expireAfterAccess);
                    }
                } else {
                    resolved.put(key, null);
                }
            } else {
                resolved.put(key, null);
            }
        }
        return resolved;
    }

    /**
     * Cache the specified values in bulk.
     *
     * @param values The values to store
     * @param redisStringCommands The redis string commands
     * @param redisKeyCommands The redis key commands
     */
    protected void putValues(
        @NonNull Map<?, ?> values,
        RedisStringCommands<byte[], byte[]> redisStringCommands,
        RedisKeyCommands<byte[], byte[]> redisKeyCommands
    ) {
        if (values.isEmpty()) {
            return;
        }

        Map<byte[], byte[]> toSave = new LinkedHashMap<>(values.size());
        Map<byte[], Long> toExpire = expireAfterWritePolicy == null ? null : new LinkedHashMap<>(values.size());
        List<byte[]> toDelete = new ArrayList<>(values.size());
        values.forEach((key, value) -> {
            byte[] serializedKey = serializeKey(key);
            if (value == null) {
                toDelete.add(serializedKey);
                return;
            }

            Optional<byte[]> serialized = valueSerializer.serialize(value);
            if (serialized.isPresent()) {
                toSave.put(serializedKey, serialized.get());
                if (toExpire != null) {
                    toExpire.put(serializedKey, expireAfterWritePolicy.getExpirationAfterWrite(value));
                }
            } else {
                toDelete.add(serializedKey);
            }
        });

        if (!toSave.isEmpty()) {
            if (toExpire != null) {
                toSave.forEach((k, v) -> redisStringCommands.psetex(k, toExpire.get(k), v));
            } else {
                redisStringCommands.mset(toSave);
            }
        }
        if (!toDelete.isEmpty()) {
            redisKeyCommands.del(toDelete.toArray(new byte[0][]));
        }
    }

    /**
     * Invalidate the values for the given keys.
     *
     * @param keys The keys to invalidate
     * @param redisKeyCommands The redis key commands
     */
    protected void invalidateValues(@NonNull Collection<?> keys, RedisKeyCommands<byte[], byte[]> redisKeyCommands) {
        if (keys.isEmpty()) {
            return;
        }
        byte[][] serializedKeys = keys.stream().map(this::serializeKey).toArray(byte[][]::new);
        redisKeyCommands.del(serializedKeys);
    }

    /**
     * @return The default keys pattern.
     */
    protected String getKeysPattern() {
        return keyPrefix + ":*";
    }

    /**
     * Serialize the key.
     *
     * @param key The key
     * @return bytes of the object
     */
    protected byte[] serializeKey(Object key) {
        return keySerializer.serialize(key).orElseThrow(() -> new IllegalArgumentException("Key cannot be null"));
    }

    /**
     * Execute a cache read with the configured retry count.
     *
     * @param supplier The read operation
     * @param <T> The result type
     * @return The operation result
     */
    protected final <T> T executeRead(Supplier<T> supplier) {
        if (readRetryOperations == null) {
            return supplier.get();
        }
        return readRetryOperations.execute(supplier);
    }

    /**
     * Execute a cache insert with the configured retry count.
     *
     * @param supplier The insert operation
     * @param <T> The result type
     * @return The operation result
     */
    protected final <T> T executeInsert(Supplier<T> supplier) {
        if (insertRetryOperations == null) {
            return supplier.get();
        }
        return insertRetryOperations.execute(supplier);
    }

    /**
     * Execute an asynchronous cache read with the configured retry count.
     *
     * @param supplier The read operation
     * @param <T> The result type
     * @return The operation stage
     */
    protected final <T> CompletionStage<T> executeReadAsync(Supplier<? extends CompletionStage<T>> supplier) {
        if (readRetryOperations == null) {
            return supplier.get();
        }
        return readRetryOperations.executeCompletionStage(supplier);
    }

    /**
     * Execute an asynchronous cache insert with the configured retry count.
     *
     * @param supplier The insert operation
     * @param <T> The result type
     * @return The operation stage
     */
    protected final <T> CompletionStage<T> executeInsertAsync(Supplier<? extends CompletionStage<T>> supplier) {
        if (insertRetryOperations == null) {
            return supplier.get();
        }
        return insertRetryOperations.executeCompletionStage(supplier);
    }

    private RetryOperations newRetryOperations(int retries, RetryOperationsFactory retryOperationsFactory) {
        if (retries <= 0) {
            return null;
        }
        return retryOperationsFactory.createRetryOperations(RetryPolicy.builder()
                .maxAttempts(retries)
                .delay(Duration.ZERO)
                .build());
    }

    private ExpirationAfterWritePolicy configureExpirationAfterWritePolicy(AbstractRedisCacheConfiguration redisCacheConfiguration, BeanLocator beanLocator) {
        Optional<Duration> expireAfterWrite = redisCacheConfiguration.getExpireAfterWrite();
        Optional<String> expirationAfterWritePolicy = redisCacheConfiguration.getExpirationAfterWritePolicy();
        if (expireAfterWrite.isPresent()) {
            Duration expiration = expireAfterWrite.get();
            return new ConstantExpirationAfterWritePolicy(expiration.toMillis());
        } else if (expirationAfterWritePolicy.isPresent()) {
            Optional<ExpirationAfterWritePolicy> policy = expirationAfterWritePolicy.map(className -> findExpirationAfterWritePolicyBean(beanLocator, className));
            return policy.orElseThrow(() -> new IllegalArgumentException("Unknown policy " + expirationAfterWritePolicy));
        }
        return null;
    }

    private ExpirationAfterWritePolicy findExpirationAfterWritePolicyBean(BeanLocator beanLocator, String className) {
        try {
            Optional<?> bean = beanLocator.findOrInstantiateBean(Class.forName(className));
            if (bean.isPresent()) {
                Object foundBean = bean.get();
                if (foundBean instanceof ExpirationAfterWritePolicy) {
                    return (ExpirationAfterWritePolicy) foundBean;
                }
                throw new ConfigurationException("Redis expiration-after-write-policy was not of type ExpirationAfterWritePolicy");
            } else {
                throw new ConfigurationException("Redis expiration-after-write-policy was not found");
            }
        } catch (ClassNotFoundException e) {
            throw new ConfigurationException("Redis expiration-after-write-policy was not found");
        }
    }

    /**
     * Deserializes a value read from Redis. Data that the value serializer cannot read, for example
     * entries written by an earlier version in a different format, is treated as a cache miss.
     *
     * @param data         The serialized value
     * @param requiredType The required type
     * @param <T>          The type of the value
     * @return The value, or empty if there is none or it cannot be read
     * @since 7.3.0
     */
    protected <T> Optional<T> deserializeValue(byte[] data, Argument<T> requiredType) {
        try {
            return valueSerializer.deserialize(data, requiredType);
        } catch (SerializationException e) {
            if (LOG.isDebugEnabled()) {
                LOG.debug("Treating unreadable value in Redis cache [{}] as a cache miss: {}", getName(), e.getMessage());
            }
            return Optional.empty();
        }
    }

    private static Optional<ObjectSerializer> resolveSerializer(Optional<Class<ObjectSerializer>> type, BeanLocator beanLocator, String property) {
        if (type.isEmpty()) {
            return Optional.empty();
        }
        Class<ObjectSerializer> serializerType = type.get();
        return Optional.of(beanLocator.findOrInstantiateBean(serializerType)
                .orElseThrow(() -> new ConfigurationException("Unable to create the Redis cache " + property + " " + serializerType.getName())));
    }

    private static ObjectSerializer findDefaultValueSerializer(BeanLocator beanLocator, ObjectSerializer keySerializer) {
        ObjectSerializer serializer;
        try {
            serializer = beanLocator.findBean(ObjectSerializer.class)
                    .orElseThrow(() -> new ConfigurationException("No ObjectSerializer bean configured. Add a JSON serializer, such as micronaut-serde-jackson, or set redis.cache.value-serializer"));
        } catch (NonUniqueBeanException e) {
            throw new ConfigurationException("Multiple ObjectSerializer beans found. Set redis.cache.value-serializer to choose the serializer for Redis cache values", e);
        }
        if (serializer == keySerializer || serializer instanceof DefaultStringKeySerializer) {
            throw new ConfigurationException("The only ObjectSerializer bean is a key serializer. Set redis.cache.value-serializer to choose the serializer for Redis cache values");
        }
        return serializer;
    }

    private DefaultStringKeySerializer newDefaultKeySerializer(RedisCacheConfiguration redisCacheConfiguration, ConversionService conversionService) {
        return new DefaultStringKeySerializer(keyPrefix, redisCacheConfiguration.getCharset(), conversionService);
    }

    private String resolveKeyPrefix(DefaultRedisCacheConfiguration defaultRedisCacheConfiguration, RedisCacheConfiguration redisCacheConfiguration) {
        String namespace = redisCacheConfiguration
                .getNamespace()
                .orElseGet(() -> defaultRedisCacheConfiguration.getNamespace().orElse(null));
        if (StringUtils.isEmpty(namespace)) {
            return redisCacheConfiguration.getCacheName();
        }
        if (namespace.endsWith(":")) {
            return namespace + redisCacheConfiguration.getCacheName();
        }
        return namespace + ":" + redisCacheConfiguration.getCacheName();
    }
}
