package io.micronaut.configuration.lettuce.docs

import io.lettuce.core.api.StatefulRedisConnection
import io.lettuce.core.support.AsyncPool
import io.micronaut.context.annotation.Property
import io.micronaut.test.extensions.junit5.annotation.MicronautTest
import jakarta.inject.Inject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

import java.util.concurrent.CompletableFuture
import scala.collection.mutable.ListBuffer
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

  @Test
  def testConnectionProvidedAfterTheWaitIsReturnedToThePool(): Unit =
    val acquired = CompletableFuture[StatefulRedisConnection[String, String]]()
    val released = ListBuffer[StatefulRedisConnection[String, String]]()
    val commands = PooledRedisCommands()
    commands.pool = new AsyncPool[StatefulRedisConnection[String, String]]:
      override def acquire(): CompletableFuture[StatefulRedisConnection[String, String]] = acquired
      override def release(connection: StatefulRedisConnection[String, String]): CompletableFuture[Void] =
        released += connection
        CompletableFuture.completedFuture(null)
      override def clear(): Unit = ()
      override def clearAsync(): CompletableFuture[Void] = CompletableFuture.completedFuture(null)
      override def close(): Unit = ()
      override def closeAsync(): CompletableFuture[Void] = CompletableFuture.completedFuture(null)

    // An interrupted thread stops waiting at once, as it does after the timeout
    Thread.currentThread().interrupt()
    assertThrows(classOf[InterruptedException], () => commands.commands())
    assertTrue(released.isEmpty)

    acquired.complete(connection)
    assertEquals(List(connection), released.toList)
