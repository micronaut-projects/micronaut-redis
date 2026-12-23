import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { PooledRedisCommands } from "./PooledRedisCommands";

@Property({ name: "redis.pool.enabled", value: "true" })
@MicronautTest
export class PooledRedisCommandsTest {
    @Inject
    private pooledRedisCommands!: PooledRedisCommands;

    @Inject
    private connection!: StatefulRedisConnection<string, string>;

    @Test
    async testPooledCommands(): Promise<void> {
        await this.pooledRedisCommands.commands();

        Assertions.assertEquals("one", await this.connection.async().get("first"));
    }
}
