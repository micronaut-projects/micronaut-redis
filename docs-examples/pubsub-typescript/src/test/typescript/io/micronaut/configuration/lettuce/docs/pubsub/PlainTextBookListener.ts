import { MessageChannel, RedisListener } from "java:io.micronaut.configuration.lettuce.pubsub.annotation";
import { MediaType } from "java:io.micronaut.http";
import { Consumes } from "java:io.micronaut.http.annotation";
import { MessageBody } from "java:io.micronaut.messaging.annotation";

@RedisListener
export class PlainTextBookListener {

    // tag::listener[]
    @Consumes(MediaType.TEXT_PLAIN)
    @MessageChannel("books.plain-text")
    receive(@MessageBody title: string): void {
        console.log(`Received plain text title ${title}`);
    }
    // end::listener[]
}
