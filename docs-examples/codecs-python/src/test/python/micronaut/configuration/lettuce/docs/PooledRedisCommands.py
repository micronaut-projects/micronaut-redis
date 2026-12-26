from typing import Annotated

from io.lettuce.core.api import StatefulRedisConnection
from io.lettuce.core.support import AsyncPool
from jakarta.inject import Inject, Singleton
from java.lang import Exception as JavaException
from java.util.concurrent import TimeUnit
from micronaut.context.annotation import Requires


@Requires(property="redis.pool.enabled", value="true")
@Singleton
class PooledRedisCommands:

    # tag::pool[]
    pool: Annotated[AsyncPool[StatefulRedisConnection[str, str]], Inject]

    def commands(self) -> None:
        acquired = self.pool.acquire()
        try:
            connection = acquired.get(5, TimeUnit.SECONDS)
        except JavaException:
            # The pool may still provide the connection later, so give it back then
            acquired.thenAccept(lambda late: self.pool.release(late))
            raise
        try:
            connection.sync().set("first", "one")
        finally:
            self.pool.release(connection).get(5, TimeUnit.SECONDS)
    # end::pool[]
