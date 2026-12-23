import { MessageChannel, RedisPubSubClient } from "java:io.micronaut.configuration.lettuce.pubsub.annotation";
import { MediaType } from "java:io.micronaut.http";
import { Produces } from "java:io.micronaut.http.annotation";
import { provided } from "micronaut";
import { BookCreated } from "./BookCreated";

@RedisPubSubClient
export abstract class BookClient {

    // tag::client[]
    @MessageChannel("books.created")
    publish(event: BookCreated): Promise<void> { return provided(); }
    // end::client[]

    // tag::clientProduces[]
    @MessageChannel("books.plain-text")
    @Produces(MediaType.TEXT_PLAIN)
    publishPlain(title: string): Promise<void> { return provided(); }
    // end::clientProduces[]
}
