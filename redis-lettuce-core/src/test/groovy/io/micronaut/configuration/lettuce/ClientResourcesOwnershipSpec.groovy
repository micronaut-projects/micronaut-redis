package io.micronaut.configuration.lettuce

import io.lettuce.core.CredentialsProvider
import io.lettuce.core.RedisClient
import io.lettuce.core.RedisCredentials
import io.lettuce.core.RedisCredentialsProvider
import io.lettuce.core.RedisURI
import io.lettuce.core.cluster.RedisClusterClient
import io.lettuce.core.resource.ClientResources
import io.lettuce.core.resource.DefaultClientResources
import io.micronaut.context.ApplicationContext
import io.micronaut.context.BeanRegistration
import io.micronaut.context.env.DevelopmentMode
import io.micronaut.context.reload.BeanRetentionPolicy
import io.micronaut.inject.BeanIdentifier
import reactor.core.publisher.Mono
import spock.lang.Specification
import spock.util.concurrent.PollingConditions

import java.lang.reflect.InvocationHandler
import java.lang.reflect.Proxy
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/**
 * Outside development mode the factories build the client resources on the calling thread and create plain Lettuce
 * clients, which leave the resources running as they shut down, as before development mode support. In development
 * mode the resources are built on a thread of the library when the context class loader is not the library's, and
 * the client shuts them down with itself.
 */
class ClientResourcesOwnershipSpec extends Specification {

    void "outside development mode the resources are built on the calling thread and the client does not own them"() {
        given:
        ClientResources built = DefaultClientResources.create()
        Thread buildThread = null
        ClientResources.Builder builder = Stub(ClientResources.Builder) {
            build() >> { buildThread = Thread.currentThread(); built }
        }
        ApplicationContext context = ApplicationContext.builder()
                .properties('redis.uri': 'redis://localhost:6379')
                .singletons(Stub(ClientResources) { mutate() >> builder })
                .start()

        when:
        RedisClient client = withForeignContextClassLoader { context.getBean(RedisClient) }

        then:
        buildThread == Thread.currentThread()
        client.getClass() == RedisClient

        when:
        context.stop()

        then:
        !built.eventExecutorGroup().isShuttingDown()

        cleanup:
        built.shutdown()
    }

    void "in development mode the resources are built on a thread of the library and the client owns them"() {
        given:
        ClientResources built = DefaultClientResources.create()
        Thread buildThread = null
        ClientResources.Builder builder = Stub(ClientResources.Builder) {
            build() >> { buildThread = Thread.currentThread(); built }
        }
        ApplicationContext context = ApplicationContext.builder()
                .properties('redis.uri': 'redis://localhost:6379', (DevelopmentMode.PROPERTY): true)
                .singletons(Stub(ClientResources) { mutate() >> builder })
                .start()

        when:
        RedisClient client = withForeignContextClassLoader { context.getBean(RedisClient) }

        then:
        buildThread != Thread.currentThread()
        buildThread.name == 'redis-client-resources'
        client.getClass() != RedisClient

        when:
        context.stop()

        then:
        built.eventExecutorGroup().isShuttingDown()

        cleanup:
        built.shutdown()
    }

    void "in development mode a client whose credentials provider is a class of the application is not retained"() {
        given:
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources resources = DefaultClientResources.create()
        URLClassLoader application = new URLClassLoader(new URL[0], getClass().classLoader)
        InvocationHandler handler = { proxy, method, args -> Mono.just(RedisCredentials.just('user', 'secret')) }
        RedisCredentialsProvider provider = (RedisCredentialsProvider) Proxy.newProxyInstance(application, [RedisCredentialsProvider] as Class[], handler)
        RedisURI withApplicationCredentials = RedisURI.create('redis://localhost:6379')
        withApplicationCredentials.credentialsProvider = provider
        RedisURI withLibraryCredentials = RedisURI.create('redis://user:secret@localhost:6379')

        when:
        RedisClient refused = clients.redisClient(resources, withApplicationCredentials)
        RedisClient refusedForReplica = clients.redisClient(resources, withLibraryCredentials, [withApplicationCredentials])
        RedisClient kept = clients.redisClient(resources, withLibraryCredentials)

        then:
        provider.getClass().classLoader == application
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('refused'), null, refused)) == BeanRetentionPolicy.Decision.REFUSE
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('replica'), null, refusedForReplica)) == BeanRetentionPolicy.Decision.REFUSE
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('kept'), null, kept)) == BeanRetentionPolicy.Decision.ABSTAIN
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('other'), null, 'other')) == BeanRetentionPolicy.Decision.ABSTAIN

        cleanup:
        resources.shutdown()
        application.close()
    }

    void "in development mode a client whose asynchronous credentials provider is a class of the application is not retained"() {
        given: 'a provider of the plain asynchronous interface, which Lettuce wraps in an adapter of its own'
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources resources = DefaultClientResources.create()
        URLClassLoader application = new URLClassLoader(new URL[0], getClass().classLoader)
        InvocationHandler handler = { proxy, method, args ->
            method.name == 'resolveCredentialsAsync' ? CompletableFuture.completedFuture(RedisCredentials.just('user', 'secret')) : false
        }
        CredentialsProvider provider = (CredentialsProvider) Proxy.newProxyInstance(application, [CredentialsProvider] as Class[], handler)
        RedisURI uri = RedisURI.create('redis://localhost:6379')
        uri.setCredentialsProvider(provider)
        RedisURI cluster = RedisURI.create('redis://localhost:7001')
        cluster.setCredentialsProvider(provider)

        when:
        RedisClient refused = clients.redisClient(resources, uri)
        RedisClusterClient refusedCluster = clients.redisClusterClient(resources, [cluster])

        then: 'the provider is checked as it was set, not as the adapter that hides its class'
        !(uri.credentialsProvider.is(provider))
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('refused'), null, refused)) == BeanRetentionPolicy.Decision.REFUSE
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('cluster'), null, refusedCluster)) == BeanRetentionPolicy.Decision.REFUSE

        and: 'the copy of the URI holds it as it was set'
        redisUriOf(refused).credentialsProviderAsync.is(provider)

        cleanup:
        refused.shutdown()
        refusedCluster.shutdown()
        application.close()
    }

    void "in development mode a cluster client owns its resources and is not retained when a node has credentials of the application"() {
        given:
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources resources = DefaultClientResources.create()
        URLClassLoader application = new URLClassLoader(new URL[0], getClass().classLoader)
        RedisURI withApplicationCredentials = RedisURI.create('redis://localhost:7001')
        withApplicationCredentials.credentialsProvider = applicationCredentials(application)
        RedisURI withLibraryCredentials = RedisURI.create('redis://user:secret@localhost:7000')

        when:
        RedisClusterClient refused = clients.redisClusterClient(resources, [withLibraryCredentials, withApplicationCredentials])
        RedisClusterClient kept = clients.redisClusterClient(resources, [withLibraryCredentials])

        then:
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('refused'), null, refused)) == BeanRetentionPolicy.Decision.REFUSE
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('kept'), null, kept)) == BeanRetentionPolicy.Decision.ABSTAIN

        when: 'the client shuts down'
        refused.shutdown()

        then: 'the resources it was built on shut down with it'
        resources.eventExecutorGroup().isShuttingDown()

        cleanup:
        kept.shutdown()
        application.close()
    }

    void "in development mode the URI of a client is copied with its sentinels, whose credentials are checked too"() {
        given:
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources resources = DefaultClientResources.create()
        URLClassLoader application = new URLClassLoader(new URL[0], getClass().classLoader)
        RedisURI uri = RedisURI.create('redis-sentinel://localhost:26379,localhost:26380/2#mymaster')
        uri.clientName = 'app'
        RedisURI library = RedisURI.create('redis-sentinel://localhost:26379/2#mymaster')

        when:
        RedisClient kept = clients.redisClient(resources, library)
        uri.sentinels[1].credentialsProvider = applicationCredentials(application)
        RedisClient refused = clients.redisClient(resources, uri)

        then:
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('kept'), null, kept)) == BeanRetentionPolicy.Decision.ABSTAIN
        clients.decide(new BeanRegistration<>(BeanIdentifier.of('refused'), null, refused)) == BeanRetentionPolicy.Decision.REFUSE

        when: 'the URI the client connects with is read'
        RedisURI copied = redisUriOf(refused)

        then: 'it is a copy, with the sentinels, the master and the database of the configured one'
        !copied.is(uri)
        copied.sentinels*.host == ['localhost', 'localhost']
        copied.sentinels*.port == [26379, 26380]
        !copied.sentinels[1].is(uri.sentinels[1])
        copied.sentinels[1].credentialsProvider.is(uri.sentinels[1].credentialsProvider)
        copied.sentinelMasterId == 'mymaster'
        copied.database == 2
        copied.clientName == 'app'

        cleanup:
        kept.shutdown()
        refused.shutdown()
        application.close()
    }

    void "in development mode resources built after the caller stopped waiting for them are shut down"() {
        given:
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources built = DefaultClientResources.create()
        CountDownLatch building = new CountDownLatch(1)
        CountDownLatch release = new CountDownLatch(1)
        ClientResources.Builder slow = Stub(ClientResources.Builder) {
            build() >> { building.countDown(); release.await(); built }
        }
        Throwable thrown = null
        boolean interrupted = false
        Thread caller = new Thread({
            withForeignContextClassLoader {
                try {
                    clients.build(slow)
                } catch (Throwable e) {
                    thrown = e
                }
                interrupted = Thread.currentThread().isInterrupted()
            }
        })

        when: 'the caller is interrupted while the resources are built'
        caller.start()
        building.await(5, TimeUnit.SECONDS)
        caller.interrupt()
        caller.join(5000)

        then: 'it gives up, with its interrupt status'
        !caller.alive
        thrown instanceof IllegalStateException
        interrupted

        when: 'the resources are built after it gave up'
        release.countDown()

        then: 'nobody owns them, so they are shut down'
        new PollingConditions(timeout: 5).eventually {
            assert built.eventExecutorGroup().isShuttingDown()
        }

        cleanup:
        release.countDown()
        built.shutdown()
    }

    void "in development mode a failure to build the resources on the thread of the library is thrown to the caller"() {
        given:
        ResourceOwningClients clients = new ResourceOwningClients()
        ClientResources.Builder failing = Stub(ClientResources.Builder) {
            build() >> { throw failure }
        }

        when:
        withForeignContextClassLoader { clients.build(failing) }

        then:
        Throwable thrown = thrown(Throwable)
        thrown.is(failure)

        where:
        failure << [new IllegalStateException('cannot build'), new AssertionError('cannot build')]
    }

    private static RedisURI redisUriOf(RedisClient client) {
        def field = RedisClient.getDeclaredField('redisURI')
        field.accessible = true
        return (RedisURI) field.get(client)
    }

    private static RedisCredentialsProvider applicationCredentials(ClassLoader application) {
        InvocationHandler handler = { proxy, method, args -> Mono.just(RedisCredentials.just('user', 'secret')) }
        return (RedisCredentialsProvider) Proxy.newProxyInstance(application, [RedisCredentialsProvider] as Class[], handler)
    }

    private static <T> T withForeignContextClassLoader(Closure<T> action) {
        Thread thread = Thread.currentThread()
        ClassLoader original = thread.contextClassLoader
        URLClassLoader foreign = new URLClassLoader(new URL[0], original)
        thread.contextClassLoader = foreign
        try {
            return action.call()
        } finally {
            thread.contextClassLoader = original
            foreign.close()
        }
    }
}
