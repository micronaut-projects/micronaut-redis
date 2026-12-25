import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { Inject, Singleton } from "java:jakarta.inject";

@Singleton
export class RedisClientCommands {

    // tag::commands[]
    @Inject
    private connection!: StatefulRedisConnection<string, string>;

    async commands(): Promise<void> {
        const commands = this.connection.async();
        await commands.set("foo", "bar");
        await commands.get("foo");
    }
    // end::commands[]
}
