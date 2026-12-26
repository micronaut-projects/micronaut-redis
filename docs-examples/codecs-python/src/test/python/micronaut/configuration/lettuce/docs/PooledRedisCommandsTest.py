from typing import Annotated

from io.lettuce.core.api import StatefulRedisConnection
from jakarta.inject import Inject
from java.util.concurrent import CompletableFuture, TimeoutException
from micronaut.context.annotation import Property
from micronaut.test.extensions.junit5.annotation import MicronautTest
from org.junit.jupiter.api import Test

from .PooledRedisCommands import PooledRedisCommands


class LatePool:
    """Provides the connection only once the test completes the future."""

    def __init__(self):
        self.acquired = CompletableFuture()
        self.released = []

    def acquire(self):
        return self.acquired

    def release(self, connection):
        self.released.append(connection)
        return CompletableFuture.completedFuture(None)


@Property(name="redis.pool.enabled", value="true")
@MicronautTest
class PooledRedisCommandsTest:
    pooled_redis_commands: Annotated[PooledRedisCommands, Inject]
    connection: Annotated[StatefulRedisConnection[str, str], Inject]

    @Test
    def test_pooled_commands(self):
        self.pooled_redis_commands.commands()

        assert self.connection.sync().get("first") == "one"

    @Test
    def test_connection_provided_after_the_wait_is_returned_to_the_pool(self):
        pool = LatePool()
        commands = PooledRedisCommands()
        commands.pool = pool

        timed_out = False
        try:
            commands.commands()
        except TimeoutException:
            timed_out = True
        assert timed_out
        assert len(pool.released) == 0

        pool.acquired.complete(self.connection)
        assert pool.released == [self.connection]
