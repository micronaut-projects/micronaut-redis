package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener
import io.micronaut.http.MediaType
import io.micronaut.http.annotation.Consumes
import io.micronaut.messaging.annotation.MessageBody

@RedisListener
class PlainTextBookListener:

  // tag::listener[]
  @Consumes(Array(MediaType.TEXT_PLAIN))
  @MessageChannel("books.plain-text")
  def receive(@MessageBody title: String): Unit =
    println(s"Received plain text title $title")
  // end::listener[]
