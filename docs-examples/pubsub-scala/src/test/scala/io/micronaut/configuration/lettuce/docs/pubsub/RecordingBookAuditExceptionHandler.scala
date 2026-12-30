package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.exception.RedisListenerException
import io.micronaut.context.annotation.Replaces
import jakarta.inject.Singleton

import java.util.concurrent.BlockingQueue
import java.util.concurrent.LinkedBlockingQueue

/** The handler of the guide, which also keeps the failures for the test. */
@Singleton
@Replaces(classOf[BookAuditExceptionHandler])
class RecordingBookAuditExceptionHandler extends BookAuditExceptionHandler:

  val failures: BlockingQueue[RedisListenerException] = LinkedBlockingQueue()

  override def handle(exception: RedisListenerException): Unit =
    super.handle(exception)
    failures.add(exception)
