import { MessageChannel, RedisListener } from "java:io.micronaut.configuration.lettuce.pubsub.annotation";
import { MessageBody } from "java:io.micronaut.messaging.annotation";
import { BookCreated } from "./BookCreated";

@RedisListener
export class BookCreatedListener {

    // tag::listener[]
    @MessageChannel("books.created")
    receive(@MessageBody event: BookCreated, @MessageChannel channel: string): void {
        console.log(`Received ${event.title} from ${channel}`);
    }
    // end::listener[]
}
