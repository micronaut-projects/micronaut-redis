import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { Requires } from "java:io.micronaut.context.annotation";
import { Inject, Named, Singleton } from "java:jakarta.inject";

@Requires({ property: "spec.name", value: "NamedConnectionTest" })
@Singleton
export class NamedConnectionCommands {

    // tag::namedConnection[]
    @Inject
    @Named("foo")
    private connection!: StatefulRedisConnection<string, string>;
    // end::namedConnection[]

    async commands(): Promise<void> {
        await this.connection.async().set("named", "foo");
    }
}
