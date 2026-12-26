package io.micronaut.configuration.lettuce.docs.pubsub

import io.micronaut.core.annotation.Introspected

import scala.beans.BeanProperty

/** The body of the messages. Jackson Databind reads the properties from getters. */
@Introspected
case class BookCreated(@BeanProperty title: String, @BeanProperty author: String)
