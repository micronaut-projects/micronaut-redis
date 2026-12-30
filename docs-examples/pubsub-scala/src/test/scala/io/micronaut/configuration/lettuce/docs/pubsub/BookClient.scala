package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.configuration.lettuce.pubsub.annotation.MessageChannel
import io.micronaut.configuration.lettuce.pubsub.annotation.RedisPubSubClient
import io.micronaut.http.MediaType
import io.micronaut.http.annotation.Produces

@RedisPubSubClient
trait BookClient:

  // tag::client[]
  @MessageChannel("books.created")
  def publish(event: BookCreated): Unit
  // end::client[]

  // tag::clientProduces[]
  @MessageChannel("books.plain-text")
  @Produces(Array(MediaType.TEXT_PLAIN))
  def publishPlain(title: String): Unit
  // end::clientProduces[]
