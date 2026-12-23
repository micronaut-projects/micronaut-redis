import { RedisPubSubPublisher } from "java:io.micronaut.configuration.lettuce.pubsub";
import { MicronautTest } from "java:io.micronaut.test.extensions.junit5.annotation";
import { Inject } from "java:jakarta.inject";
import { Assertions, Test } from "java:org.junit.jupiter.api";
import { BookClient } from "./BookClient";
import { BookCreated } from "./BookCreated";
import { BookEventRecorder } from "./BookEventRecorder";
import { BookPublisher } from "./BookPublisher";

@MicronautTest
export class BookPubSubTest {
    @Inject
    private publisher!: RedisPubSubPublisher;

    @Inject
    private bookPublisher!: BookPublisher;

    @Inject
    private bookClient!: BookClient;

    @Inject
    private recorder!: BookEventRecorder;

    @Test
    async testPublisherAndClientPublishJsonEvents(): Promise<void> {
        this.bookPublisher.publish(new BookCreated("Dune", "Frank Herbert"));
        await this.bookClient.publish(new BookCreated("Neuromancer", "William Gibson"));

        const created = await this.received(2, () => this.recorder.createdMessages());
        Assertions.assertEquals(
            "books.created:Dune:Frank Herbert,books.created:Neuromancer:William Gibson",
            created.sort().join()
        );
    }

    @Test
    async testClientPublishesPlainText(): Promise<void> {
        await this.bookClient.publishPlain("Foundation");

        const plain = await this.received(1, () => this.recorder.plainMessages());
        Assertions.assertEquals("Foundation", plain.join());
    }

    @Test
    async testFailureOfTheAuditListenerIsHandled(): Promise<void> {
        this.publisher.publish("books.audit", new BookCreated("Dune", "Frank Herbert"));

        const failures = await this.received(1, () => this.recorder.failedChannels());
        Assertions.assertEquals("books.audit", failures.join());
    }

    private async received(count: number, messages: () => string[]): Promise<string[]> {
        const deadline = Date.now() + 10_000;
        while (messages().length < count && Date.now() < deadline) {
            await new Promise<void>(resolve => setTimeout(resolve, 50));
        }
        return [...messages()];
    }
}
