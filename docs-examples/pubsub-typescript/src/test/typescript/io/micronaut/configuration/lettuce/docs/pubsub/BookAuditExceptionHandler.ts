import { RedisListenerException, RedisListenerExceptionHandler } from "java:io.micronaut.configuration.lettuce.pubsub.exception";
import { Singleton } from "java:jakarta.inject";

@Singleton
export class BookAuditExceptionHandler implements RedisListenerExceptionHandler {

    // tag::handler[]
    handle(exception: RedisListenerException): void {
        console.error(`Redis listener failure on ${exception.getMessageChannel()}: ${exception.getMessage()}`);
    }
    // end::handler[]
}
