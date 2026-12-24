package io.micronaut.configuration.lettuce.docs

import io.micronaut.test.support.TestPropertyProvider
import org.junit.jupiter.api.TestInstance
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

import java.util

// tag::container[]
class RedisContainer extends GenericContainer[RedisContainer](DockerImageName.parse("redis:6.2.6"))

object AbstractRedisTest:
  val RedisPort = 6379
  val Redis: RedisContainer = RedisContainer()
    .withExposedPorts(RedisPort)
    .waitingFor(Wait.forLogMessage(".*Ready to accept connections.*\\n", 1))

// end::container[]
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
// tag::container[]
abstract class AbstractRedisTest extends TestPropertyProvider:
  import AbstractRedisTest.*

  override def getProperties: util.Map[String, String] =
    if !Redis.isRunning then Redis.start()
    util.Map.of("redis.uri", s"redis://${Redis.getHost}:${Redis.getMappedPort(RedisPort)}")
// end::container[]
