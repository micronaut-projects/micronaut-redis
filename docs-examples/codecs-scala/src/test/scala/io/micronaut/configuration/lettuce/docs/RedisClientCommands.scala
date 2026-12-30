package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import jakarta.inject.Inject
import jakarta.inject.Singleton

import scala.compiletime.uninitialized

@Singleton
class RedisClientCommands:

  // tag::commands[]
  @Inject
  var connection: StatefulRedisConnection[String, String] = uninitialized

  def commands(): Unit =
    val commands = connection.sync()
    commands.set("foo", "bar")
    commands.get("foo")
  // end::commands[]
