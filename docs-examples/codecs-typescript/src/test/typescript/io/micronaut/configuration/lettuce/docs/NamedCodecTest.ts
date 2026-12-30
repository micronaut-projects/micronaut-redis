import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject, Named } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import type { bytes } from "micronaut";

@Property({ name: "spec.name", value: "NamedCodecTest" })
@MicronautTest
export class NamedCodecTest {
    @Inject
    @Named("foo")
    private fooConnection!: StatefulRedisConnection<bytes, bytes>;

    @Inject
    @Named("bar")
    private barConnection!: StatefulRedisConnection<string, string>;

    @Test
    async testNamedCodecs(): Promise<void> {
        const key = new TextEncoder().encode("foo-key");
        const fooCommands = this.fooConnection.async();
        await fooCommands.set(key, new TextEncoder().encode("foo-value"));
        const barCommands = this.barConnection.async();
        await barCommands.set("bar-key", "bar-value");

        Assertions.assertEquals("foo-value", new TextDecoder().decode(await fooCommands.get(key)));
        Assertions.assertEquals("bar-value", await barCommands.get("bar-key"));
    }
}
