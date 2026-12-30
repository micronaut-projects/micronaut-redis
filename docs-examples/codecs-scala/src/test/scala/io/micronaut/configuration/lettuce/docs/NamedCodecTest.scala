package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import jakarta.inject.Named
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

import java.nio.charset.StandardCharsets.UTF_8
import java.util
import scala.compiletime.uninitialized
import scala.jdk.CollectionConverters.*

@Property(name = "spec.name", value = "NamedCodecTest")
@MicronautTest
class NamedCodecTest extends AbstractRedisTest:

  @Inject
  @Named("foo")
  var fooConnection: StatefulRedisConnection[Array[Byte], Array[Byte]] = uninitialized

  @Inject
  @Named("bar")
  var barConnection: StatefulRedisConnection[String, String] = uninitialized

  override def getProperties: util.Map[String, String] =
    val properties = super.getProperties.asScala.toMap
    val uri = properties("redis.uri")
    (properties ++ Map("redis.servers.foo.uri" -> uri, "redis.servers.bar.uri" -> uri)).asJava

  @Test
  def testNamedCodecs(): Unit =
    val key = "foo-key".getBytes(UTF_8)
    val value = "foo-value".getBytes(UTF_8)
    val fooCommands = fooConnection.sync()
    fooCommands.set(key, value)
    val barCommands = barConnection.sync()
    barCommands.set("bar-key", "bar-value")

    assertArrayEquals(value, fooCommands.get(key))
    assertEquals("bar-value", barCommands.get("bar-key"))
