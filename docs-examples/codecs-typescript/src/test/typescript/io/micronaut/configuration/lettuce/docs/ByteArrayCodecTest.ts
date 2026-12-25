import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { ByteArrayCodec, RedisCodec } from "java:io.lettuce.core.codec";
import { Property } from "java:io.micronaut.context.annotation";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import type { bytes } from "micronaut";

@Property({ name: "spec.name", value: "ByteArrayCodecTest" })
@MicronautTest
export class ByteArrayCodecTest {
    @Inject
    private codec!: RedisCodec<bytes, bytes>;

    // tag::typedConnection[]
    @Inject
    private connection!: StatefulRedisConnection<bytes, bytes>;
    // end::typedConnection[]

    @Test
    async testByteArrayCodec(): Promise<void> {
        Assertions.assertSame(ByteArrayCodec.INSTANCE, this.codec);

        const key = new TextEncoder().encode("bytes");
        const commands = this.connection.async();
        await commands.set(key, new TextEncoder().encode("value"));

        Assertions.assertEquals("value", new TextDecoder().decode(await commands.get(key)));
    }
}
