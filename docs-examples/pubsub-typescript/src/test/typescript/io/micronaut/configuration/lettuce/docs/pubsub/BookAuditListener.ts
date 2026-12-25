import { MessageChannel, RedisListener } from "java:io.micronaut.configuration.lettuce.pubsub.annotation";
import { MessageBody } from "java:io.micronaut.messaging.annotation";
import { BookAuditExceptionHandler } from "./BookAuditExceptionHandler";
import { BookCreated } from "./BookCreated";

@RedisListener
export class BookAuditListener {

    // tag::listener[]
    @MessageChannel({ value: "books.audit", exceptionHandler: BookAuditExceptionHandler })
    receive(@MessageBody event: BookCreated): void {
        throw new Error(`Could not audit ${event.title}`);
    }
    // end::listener[]
}
