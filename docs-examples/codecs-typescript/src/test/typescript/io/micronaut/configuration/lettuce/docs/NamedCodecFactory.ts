import { ByteArrayCodec, RedisCodec, StringCodec } from "java:io.lettuce.core.codec";
import { Factory, Requires } from "java:io.micronaut.context.annotation";
import { Named, Singleton } from "java:jakarta.inject";
import type { bytes } from "micronaut";

@Requires({ property: "spec.name", value: "NamedCodecTest" })
// tag::namedCodec[]
@Factory
export class NamedCodecFactory {
// end::namedCodec[]

// tag::namedCodec2[]
    @Singleton
    @Named("foo")
    fooCodec(): RedisCodec<bytes, bytes> {
        return ByteArrayCodec.INSTANCE;
    }

    @Singleton
    @Named("bar")
    barCodec(): RedisCodec<string, string> {
        return StringCodec.ASCII;
    }
}
// end::namedCodec2[]
