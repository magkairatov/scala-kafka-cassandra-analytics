package com.github.magkairatov

import akka.actor.ActorSystem
import akka.stream.alpakka.cassandra.CassandraSessionSettings
import akka.stream.alpakka.cassandra.scaladsl.CassandraSessionRegistry

class Cassandra_Session(implicit system: ActorSystem) {
  private val cs = CassandraSessionRegistry.get(system).sessionFor(CassandraSessionSettings())
}

object Cassandra_Session {
  private var instance: Cassandra_Session = null
  def get(implicit system: ActorSystem) = {
    if (instance == null) {
      instance = new Cassandra_Session()
    }
    instance.cs
  }
}
