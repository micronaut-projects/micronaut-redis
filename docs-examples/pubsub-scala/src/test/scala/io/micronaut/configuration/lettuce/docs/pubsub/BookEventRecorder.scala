package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisListener
import io.micronaut.http.MediaType
import io.micronaut.http.annotation.Consumes
import io.micronaut.messaging.annotation.MessageBody

import java.util.concurrent.BlockingQueue
import java.util.concurrent.LinkedBlockingQueue

/** Records the messages published by the documented publisher and client, next to the documented listeners. */
@RedisListener
class BookEventRecorder:

  val createdEvents: BlockingQueue[String] = LinkedBlockingQueue()
  val plainEvents: BlockingQueue[String] = LinkedBlockingQueue()

  @MessageChannel("books.created")
  def created(@MessageBody event: BookCreated, @MessageChannel channel: String): Unit =
    createdEvents.add(s"$channel:${event.title}:${event.author}")

  @Consumes(Array(MediaType.TEXT_PLAIN))
  @MessageChannel("books.plain-text")
  def plain(@MessageBody body: String): Unit =
    plainEvents.add(body)
