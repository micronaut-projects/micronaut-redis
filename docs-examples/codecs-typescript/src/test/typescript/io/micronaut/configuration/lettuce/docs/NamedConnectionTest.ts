import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject, Named } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { NamedConnectionCommands } from "./NamedConnectionCommands";

@Property({ name: "spec.name", value: "NamedConnectionTest" })
@MicronautTest
export class NamedConnectionTest {
    @Inject
    private namedConnectionCommands!: NamedConnectionCommands;

    @Inject
    @Named("foo")
    private fooConnection!: StatefulRedisConnection<string, string>;

    @Test
    async testNamedConnection(): Promise<void> {
        await this.namedConnectionCommands.commands();

        Assertions.assertEquals("foo", await this.fooConnection.async().get("named"));
    }
}
