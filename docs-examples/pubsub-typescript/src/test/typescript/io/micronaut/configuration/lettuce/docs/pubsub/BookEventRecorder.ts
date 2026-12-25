import { MessageChannel, RedisListener } from "java:io.micronaut.configuration.lettuce.pubsub.annotation";
import { OneObject } from "java:io.micronaut.context.typescript";
import { MediaType } from "java:io.micronaut.http";
import { Consumes } from "java:io.micronaut.http.annotation";
import { MessageBody } from "java:io.micronaut.messaging.annotation";
import { BookCreated } from "./BookCreated";

/**
 * Records the messages published by the documented publisher and client, next to the documented listeners.
 */
@OneObject
@RedisListener
export class BookEventRecorder {
    private readonly created: string[] = [];
    private readonly plain: string[] = [];
    private readonly failures: string[] = [];

    @MessageChannel("books.created")
    createdEvent(@MessageBody event: BookCreated, @MessageChannel channel: string): void {
        this.created.push(`${channel}:${event.title}:${event.author}`);
    }

    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel("books.plain-text")
    plainEvent(@MessageBody body: string): void {
        this.plain.push(body);
    }

    failed(channel: string): void {
        this.failures.push(channel);
    }

    createdMessages(): string[] {
        return this.created;
    }

    plainMessages(): string[] {
        return this.plain;
    }

    failedChannels(): string[] {
        return this.failures;
    }
}
