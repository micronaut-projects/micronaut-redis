package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.exception.RedisListenerException
import io.micronaut.configuration.lettuce.pubsub.exception.RedisListenerExceptionHandler
import jakarta.inject.Singleton

@Singleton
class BookAuditExceptionHandler extends RedisListenerExceptionHandler:

  // tag::handler[]
  override def handle(exception: RedisListenerException): Unit =
    Console.err.println(s"Redis listener failure on ${exception.getMessageChannel}: ${exception.getMessage}")
  // end::handler[]
