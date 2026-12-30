package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.micronaut.context.annotation.Requires
import jakarta.inject.Inject
import jakarta.inject.Named
import jakarta.inject.Singleton

import scala.compiletime.uninitialized

@Requires(property = "spec.name", value = "NamedConnectionTest")
@Singleton
class NamedConnectionCommands:

  // tag::namedConnection[]
  @Inject
  @Named("foo")
  var connection: StatefulRedisConnection[String, String] = uninitialized
  // end::namedConnection[]

  def commands(): Unit = connection.sync().set("named", "foo")
