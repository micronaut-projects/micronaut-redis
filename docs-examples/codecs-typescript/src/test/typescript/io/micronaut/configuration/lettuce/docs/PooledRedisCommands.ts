import { StatefulRedisConnection } from "java:io.lettuce.core.api";
import { AsyncPool } from "java:io.lettuce.core.support";
import { Requires } from "java:io.micronaut.context.annotation";
import { Inject, Singleton } from "java:jakarta.inject";

@Requires({ property: "redis.pool.enabled", value: "true" })
@Singleton
export class PooledRedisCommands {

    // tag::pool[]
    @Inject
    private pool!: AsyncPool<StatefulRedisConnection<string, string>>;

    async commands(): Promise<void> {
        const connection = await this.pool.acquire();
        try {
            await connection.async().set("first", "one");
        } finally {
            await this.pool.release(connection);
        }
    }
    // end::pool[]
}
