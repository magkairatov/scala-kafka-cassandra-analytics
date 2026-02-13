package com.github.magkairatov

import java.net.InetAddress
import akka.actor.ActorSystem
import akka.stream.Materializer
import com.typesafe.config.{Config, ConfigFactory}
import org.slf4j.LoggerFactory
import akka.http.scaladsl.{ClientTransport, Http}

import java.net.InetSocketAddress
import scala.concurrent.Await
import scala.concurrent.duration._
import java.net.InetSocketAddress
import akka.actor.ActorSystem
import akka.NotUsed
import akka.http.scaladsl.{ClientTransport, Http}
import akka.http.scaladsl.settings.{ClientConnectionSettings, ConnectionPoolSettings}
import akka.http.scaladsl.model.ws._
import akka.stream.scaladsl._

object Entry extends App {
  implicit val config: Config = ConfigFactory.load()
  val clusterName = config.getString("application.cluster-name")

  val localhost: InetAddress = InetAddress.getLocalHost
  lazy val nodeId = Option(localhost.getHostName) filterNot (_.isEmpty) getOrElse localhost.getHostAddress
  lazy val cores = Runtime.getRuntime.availableProcessors

  implicit val log = LoggerFactory.getLogger("app")

  implicit val system = ActorSystem("system")
  implicit val mat = Materializer(system)
  implicit val executionContext = system.dispatchers.defaultGlobalDispatcher

  val proxyHost = "137.136.51.120"
  val proxyPort = 9090

  val httpsProxyTransport = ClientTransport.httpsProxy(InetSocketAddress.createUnresolved(proxyHost, proxyPort))

  val settings = ConnectionPoolSettings(system)
    .withConnectionSettings(ClientConnectionSettings(system)
      .withTransport(httpsProxyTransport))

  val kafkaAvroSer = Kafka_Streams_Core.KafkaSettingsAvroSerWithProducer(config, system)

  log.info(s"'${config.getString("application.name")}', version ${config.getString("application.version")}, node ${nodeId}, ip ${localhost.getHostAddress}, cpu cores ${cores}")

  var hostsList = List("localhost")
  if (System.getProperty("http.nonProxyHosts") != null && System.getProperty("http.nonProxyHosts").nonEmpty) {
    hostsList = hostsList ++ System.getProperty("http.nonProxyHosts").split('|')
  }
  if (config.getString("proxy.non_proxy_hosts") != null && config.getString("proxy.non_proxy_hosts").nonEmpty) {
    hostsList = hostsList ++ config.getString("proxy.non_proxy_hosts").split(',')
  }
  System.setProperty("http.nonProxyHosts",hostsList.distinct.mkString("|"))

  log.info(s"'${config.getString("application.name")}' configured no proxy hosts for jvm: ${hostsList.distinct.mkString("|")}'")

  val flow101 = new Kafka_Flow_001

  val cluster_log = LoggerFactory.getLogger("cluster")

  flow101.run()

  Await.result(system.whenTerminated, Duration.Inf)

  log.info(s"${clusterName} is terminated")
}
