package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import scala.compiletime.uninitialized

@MicronautTest
class RedisClientCommandsTest extends AbstractRedisTest:

  @Inject
  var redisClientCommands: RedisClientCommands = uninitialized

  @Inject
  var connection: StatefulRedisConnection[String, String] = uninitialized

  @Test
  def testCommands(): Unit =
    redisClientCommands.commands()

    assertEquals("bar", connection.sync().get("foo"))
