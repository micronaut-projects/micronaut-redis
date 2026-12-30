import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { RedisClientCommands } from "./RedisClientCommands";

@MicronautTest
export class RedisClientCommandsTest {
    @Inject
    private redisClientCommands!: RedisClientCommands;

    @Inject
    private connection!: StatefulRedisConnection<string, string>;

    @Test
    async testCommands(): Promise<void> {
        await this.redisClientCommands.commands();

        Assertions.assertEquals("bar", await this.connection.async().get("foo"));
    }
}
