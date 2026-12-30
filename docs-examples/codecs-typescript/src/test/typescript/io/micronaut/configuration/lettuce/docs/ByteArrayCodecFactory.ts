import { ByteArrayCodec, RedisCodec } from "java:io.lettuce.core.codec";
import { Factory, Requires } from "java:io.micronaut.context.annotation";
import { Singleton } from "java:jakarta.inject";
import type { bytes } from "micronaut";

@Requires({ property: "spec.name", value: "ByteArrayCodecTest" })
// tag::codecFactory[]
@Factory
export class ByteArrayCodecFactory {

    @Singleton
    redisCodec(): RedisCodec<bytes, bytes> {
        return ByteArrayCodec.INSTANCE;
    }
}
// end::codecFactory[]
