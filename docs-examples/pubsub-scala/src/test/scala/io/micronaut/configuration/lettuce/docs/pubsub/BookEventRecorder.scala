package io.micronaut.configuration.lettuce.docs.pubsub

import io.lettuce.core.pubsub.RedisPubSubAdapter
import io.lettuce.core.pubsub.StatefulRedisPubSubConnection
import jakarta.inject.Singleton

import java.util.concurrent.BlockingQueue
import java.util.concurrent.LinkedBlockingQueue

/**
 * Records the messages published by the documented publisher and client. It subscribes through Lettuce, because
 * Micronaut Scala 1.0.0-M3 cannot compile a class with `@RedisListener`.
 */
@Singleton
class BookEventRecorder(connection: StatefulRedisPubSubConnection[String, String]):

  val created: BlockingQueue[String] = LinkedBlockingQueue()
  val plain: BlockingQueue[String] = LinkedBlockingQueue()

  connection.addListener(new RedisPubSubAdapter[String, String]:
    override def message(channel: String, message: String): Unit = channel match
      case "books.created" => created.add(message)
      case "books.plain-text" => plain.add(message)
  )
  connection.sync().subscribe("books.created", "books.plain-text")
