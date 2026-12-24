package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.codec.ByteArrayCodec
import io.lettuce.core.codec.RedisCodec
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Test

import java.nio.charset.StandardCharsets.UTF_8
import scala.compiletime.uninitialized

@Property(name = "spec.name", value = "ByteArrayCodecTest")
@MicronautTest
class ByteArrayCodecTest extends AbstractRedisTest:

  @Inject
  var codec: RedisCodec[Array[Byte], Array[Byte]] = uninitialized

  // tag::typedConnection[]
  @Inject
  var connection: StatefulRedisConnection[Array[Byte], Array[Byte]] = uninitialized
  // end::typedConnection[]

  @Test
  def testByteArrayCodec(): Unit =
    assertSame(ByteArrayCodec.INSTANCE, codec)
    val key = "bytes".getBytes(UTF_8)
    val value = "value".getBytes(UTF_8)

    val commands = connection.sync()
    commands.set(key, value)

    assertArrayEquals(value, commands.get(key))
