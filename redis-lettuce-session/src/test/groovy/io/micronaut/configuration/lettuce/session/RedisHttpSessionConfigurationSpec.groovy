package io.micronaut.configuration.lettuce.session

import io.micronaut.context.ApplicationContext
import io.micronaut.core.serialize.JdkSerializer
import io.micronaut.core.serialize.ObjectSerializer
import io.micronaut.json.JsonObjectSerializer
import spock.lang.Specification

class RedisHttpSessionConfigurationSpec extends Specification {

    void "JdkSerializer is not an ObjectSerializer bean candidate"() {
        given:
        ApplicationContext applicationContext = ApplicationContext.run()

        expect:
        applicationContext.getBean(ObjectSerializer) instanceof JsonObjectSerializer
        applicationContext.getBeansOfType(ObjectSerializer).every { !(it instanceof JdkSerializer) }

        cleanup:
        applicationContext.close()
    }

    void "namespace updates derived session defaults"() {
        given:
        def configuration = new RedisHttpSessionConfiguration()

        when:
        configuration.setNamespace("myapp:sessions:")

        then:
        configuration.namespace == "myapp:sessions:"
        configuration.activeSessionsKey == "myapp:sessions:active-sessions"
        configuration.sessionCreatedTopic == "myapp:sessions:event:session-created"
    }

    void "explicit session keys are preserved across namespace changes"() {
        given:
        def configuration = new RedisHttpSessionConfiguration()

        when:
        configuration.setActiveSessionsKey("shared:active-sessions")
        configuration.setSessionCreatedTopic("shared:event:session-created")
        configuration.setNamespace("myapp:sessions:")

        then:
        configuration.activeSessionsKey == "shared:active-sessions"
        configuration.sessionCreatedTopic == "shared:event:session-created"
    }
}
