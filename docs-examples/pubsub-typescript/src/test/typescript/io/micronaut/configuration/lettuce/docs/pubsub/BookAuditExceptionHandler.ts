import { RedisListenerException, RedisListenerExceptionHandler } from "java:io.micronaut.configuration.lettuce.pubsub.exception";
import { Singleton } from "java:jakarta.inject";
import { BookEventRecorder } from "./BookEventRecorder";

@Singleton
export class BookAuditExceptionHandler implements RedisListenerExceptionHandler {

    constructor(private readonly recorder: BookEventRecorder) {
    }

    // tag::handler[]
    handle(exception: RedisListenerException): void {
        console.error(`Redis listener failure on ${exception.getMessageChannel()}: ${exception.getMessage()}`);
        // end::handler[]
        this.recorder.failed(exception.getMessageChannel());
        // tag::handler[]
    }
    // end::handler[]
}
