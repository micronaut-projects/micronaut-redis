/*
 * Copyright 2017-2026 original authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.micronaut.configuration.lettuce;

import io.micronaut.context.BeanLocator;
import io.micronaut.context.event.BeanCreatedEvent;
import io.micronaut.context.event.BeanCreatedEventListener;
import io.micronaut.core.annotation.Internal;
import jakarta.inject.Singleton;

/**
 * Gives the {@link NamedRedisClientFactory} the context creates the bean locator of the context, which its deprecated
 * methods, that create the beans from the configuration alone, look up what the beans are built from with. The factory
 * does not receive it as a dependency, since development mode could not keep a bean whose factory holds the context.
 *
 * @author graemerocher
 * @since 7.3.0
 */
@Internal
@Singleton
@SuppressWarnings("rawtypes")
final class NamedRedisClientFactoryLocator implements BeanCreatedEventListener<NamedRedisClientFactory> {

    private final BeanLocator beanLocator;

    /**
     * @param beanLocator The bean locator of the context
     */
    NamedRedisClientFactoryLocator(BeanLocator beanLocator) {
        this.beanLocator = beanLocator;
    }

    @Override
    public NamedRedisClientFactory onCreated(BeanCreatedEvent<NamedRedisClientFactory> event) {
        NamedRedisClientFactory factory = event.getBean();
        factory.locateWith(beanLocator);
        return factory;
    }
}
