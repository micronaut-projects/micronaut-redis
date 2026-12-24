package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.redis.testcontainers.Redis
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import io.micronaut.test.support.TestPropertyProvider
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance

import java.util
import java.util.concurrent.TimeUnit
import scala.compiletime.uninitialized

@MicronautTest
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class BookPubSubTest extends TestPropertyProvider:

  @Inject
  var bookPublisher: BookPublisher = uninitialized

  @Inject
  var bookClient: BookClient = uninitialized

  @Inject
  var recorder: BookEventRecorder = uninitialized

  override def getProperties: util.Map[String, String] = Redis.getProperties

  @Test
  def testPublisherAndClientPublishJsonEvents(): Unit =
    bookPublisher.publish(BookCreated("Dune", "Frank Herbert"))
    bookClient.publish(BookCreated("Neuromancer", "William Gibson"))

    assertEquals(
      Set(
        """{"title":"Dune","author":"Frank Herbert"}""",
        """{"title":"Neuromancer","author":"William Gibson"}"""
      ),
      Set.fill(2)(recorder.created.poll(10, TimeUnit.SECONDS))
    )

  @Test
  def testClientPublishesPlainText(): Unit =
    bookClient.publishPlain("Foundation")

    assertEquals("Foundation", recorder.plain.poll(10, TimeUnit.SECONDS))
