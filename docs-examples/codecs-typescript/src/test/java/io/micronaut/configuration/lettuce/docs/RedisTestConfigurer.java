package io.micronaut.configuration.lettuce.docs;

import io.micronaut.context.ApplicationContextBuilder;
import io.micronaut.context.ApplicationContextConfigurer;
import io.micronaut.context.annotation.ContextConfigurer;
import io.micronaut.redis.testcontainers.Redis;

import java.util.Map;

/**
 * Points every test application context of this project at the shared Redis test container.
 * <p>
 * The configurer is written in Java because the properties are needed before the
 * event loops of the application exist, so neither a TypeScript {@code TestPropertyProvider} test
 * class nor a TypeScript {@code ApplicationContextConfigurer} can supply them.
 */
@ContextConfigurer
public class RedisTestConfigurer implements ApplicationContextConfigurer {

    @Override
    public void configure(ApplicationContextBuilder builder) {
        String uri = Redis.getContainer().getRedisURI();
        builder.properties(Map.of(
            "redis.uri", uri,
            // another database than the default connection uses, so that a test can tell the two apart
            "redis.servers.foo.uri", uri + "/1",
            "redis.servers.bar.uri", uri
        ));
    }
}
