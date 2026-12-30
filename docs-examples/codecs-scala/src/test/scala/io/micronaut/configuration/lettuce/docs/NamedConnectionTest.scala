package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import jakarta.inject.Named
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.util
import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*

@Property(name = "spec.name", value = "NamedConnectionTest")
@MicronautTest
class NamedConnectionTest extends AbstractRedisTest:

  @Inject
  var namedConnectionCommands: NamedConnectionCommands = uninitialized

  @Inject
  @Named("foo")
  var fooConnection: StatefulRedisConnection[String, String] = uninitialized

  override def getProperties: util.Map[String, String] =
    val properties = super.getProperties.asScala.toMap
    // Another logical database than the one of the default connection
    (properties + ("redis.servers.foo.uri" -> s"${properties("redis.uri")}/1")).asJava

  @Test
  def testNamedConnection(): Unit =
    namedConnectionCommands.commands()

    assertEquals("foo", fooConnection.sync().get("named"))
