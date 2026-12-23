import { Serdeable } from "java:io.micronaut.serde.annotation";

@Serdeable
export class BookCreated {
    constructor(public title: string, public author: string) {
    }
}
