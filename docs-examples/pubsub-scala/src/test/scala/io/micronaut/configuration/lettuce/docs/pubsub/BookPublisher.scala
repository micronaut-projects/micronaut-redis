package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.RedisPubSubPublisher
import jakarta.inject.Singleton

@Singleton
class BookPublisher(publisher: RedisPubSubPublisher):

  // tag::publisher[]
  def publish(event: BookCreated): Unit =
    publisher.publish("books.created", event)
  // end::publisher[]
