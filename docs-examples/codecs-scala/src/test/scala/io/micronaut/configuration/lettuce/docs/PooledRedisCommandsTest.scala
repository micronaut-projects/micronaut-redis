package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import scala.compiletime.uninitialized

@Property(name = "redis.pool.enabled", value = "true")
@MicronautTest
class PooledRedisCommandsTest extends AbstractRedisTest:

  @Inject
  var pooledRedisCommands: PooledRedisCommands = uninitialized

  @Inject
  var connection: StatefulRedisConnection[String, String] = uninitialized

  @Test
  def testPooledCommands(): Unit =
    pooledRedisCommands.commands()

    assertEquals("one", connection.sync().get("first"))
