import { RedisPubSubPublisher } from "java:io.micronaut.configuration.lettuce.pubsub";
import { Singleton } from "java:jakarta.inject";
import { BookCreated } from "./BookCreated";

@Singleton
export class BookPublisher {
    constructor(private readonly publisher: RedisPubSubPublisher) {
    }

    // tag::publisher[]
    publish(event: BookCreated): void {
        this.publisher.publish("books.created", event);
    }
    // end::publisher[]
}
