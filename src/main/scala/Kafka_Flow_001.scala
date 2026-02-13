package com.github.magkairatov

import akka.NotUsed
import akka.actor.ActorSystem
import akka.http.scaladsl.model.HttpMessage.AlreadyDiscardedEntity.future
import akka.http.scaladsl.model.ws.{Message, TextMessage, WebSocketRequest}
import akka.stream.scaladsl.Source
import kz.altyn.bi.msv018.Entry.settings
import net.liftweb.json.Extraction.decompose
import net.liftweb.json.{DefaultFormats, Formats, ShortTypeHints}
import net.liftweb.json.Serialization.write
import spray.json.DefaultJsonProtocol.{DoubleJsonFormat, JsValueFormat, StringJsonFormat, arrayFormat, jsonFormat1, jsonFormat2, mapFormat}

import java.time.LocalDate
import java.time.temporal.ChronoUnit
import java.util.Date
//import akka.http.impl.util.JavaAccessors.{HttpEntity, HttpRequest}
import akka.http.scaladsl.Http
import akka.kafka.scaladsl.Consumer
import akka.kafka.{ConsumerSettings, Subscriptions}
import akka.stream.alpakka.cassandra.scaladsl.CassandraSource
import akka.stream.alpakka.jms.scaladsl.JmsProducer
import akka.stream.alpakka.jms.{JmsMapMessage, JmsProducerSettings, JmsType}
import akka.stream.scaladsl.GraphDSL.Implicits._
import akka.stream.scaladsl.{Broadcast, Flow, GraphDSL, RunnableGraph, Sink}
import akka.stream.{ActorAttributes, ClosedShape, Materializer, RestartSettings}
import com.sksamuel.avro4s.RecordFormat
import com.typesafe.config.Config
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.Logger
import akka.stream.scaladsl.RestartSource
import spray.json._
import akka.http.scaladsl.unmarshalling._
import akka.http.scaladsl.common.EntityStreamingSupport
import akka.http.scaladsl.common.JsonEntityStreamingSupport
import akka.http.scaladsl.model.{ContentTypes, HttpMethods}
import akka.http.scaladsl.model._
import HttpMethods._
import akka.http.scaladsl.server.Directives
import akka.http.scaladsl.marshallers.sprayjson.SprayJsonSupport
import spray.json._
import java.sql.Timestamp


import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}
import java.time.{Instant, ZoneId, ZonedDateTime}
import java.text.SimpleDateFormat


class Kafka_Flow_001(implicit mat: Materializer,
                     log: Logger,
                     system: ActorSystem,
                     config: Config
                    ) extends Kafka_Flow_000 {

  implicit val cassandraSession = Cassandra_Session.get

  case class epd(
                  TCOUNT: String,
                  PDT: String,
                  D_SUM: Double,
                  C_SUM: Double,
                  D_CNT: Int,
                  C_CNT: Int,
                  STAMP: Long,
                  AM: Double,
                  TAM: Double,
                  TCUR: String
                )

  case class epid(
                   TCOUNT: String,
                   var MNTH_D_SUM: Double,
                   var MNTH_C_SUM: Double,
                   var MNTH_D_AVG: Double,
                   var MNTH_C_AVG: Double,
                   var PREVMNTH_D_SUM: Double,
                   var PREVMNTH_C_SUM: Double,
                   var PREVMNTH_D_DAILY_AVG: Double,
                   var PREVMNTH_C_DAILY_AVG: Double,
                   var PREV2WKS_D_SUM: Double,
                   var PREV2WKS_C_SUM: Double,
                   var PREV2WKS_D_DAILY_AVG: Double,
                   var PREV2WKS_C_DAILY_AVG: Double,
                   D_SUM: Double,
                   C_SUM: Double,
                   var YSTRD_D: Double,
                   var YSTRD_C: Double,
                   PDT: String,
                   STAMP: String,
                   AM: Double,
                   TAM: Double,
                   TCUR: String,
                   var HIST_RECORDS: Seq[HistoricalRecord] = Seq.empty
                 )

  case class ddt(
                  var TOD: LocalDate,
                  var YSTRD: LocalDate,
                  var OPDT: String,
                  var ODSUM: Double,
                  var OCSUM: Double,
                  var TPDT: String,
                  var TDSUM: Double,
                  var TCSUM: Double,
                  var THPDT: String,
                  var THDSUM: Double,
                  var THCSUM: Double,
                  var FPDT: String,
                  var FDSUM: Double,
                  var FCSUM: Double,
                  var FVPDT: String,
                  var FVDSUM: Double,
                  var FVCSUM: Double
                 )

  case class rwk(
                  TCOUNT: Option[String],
                  MNTH_D_SUM: Option[Double],
                  MNTH_C_SUM: Option[Double],
                  MNTH_D_AVG: Option[Double],
                  MNTH_C_AVG: Option[Double],
                  PREVMNTH_D_SUM: Option[Double],
                  PREVMNTH_C_SUM: Option[Double],
                  PREVMNTH_D_DAILY_AVG: Option[Double],
                  PREVMNTH_C_DAILY_AVG: Option[Double],
                  PREV2WKS_D_SUM: Option[Double],
                  PREV2WKS_C_SUM: Option[Double],
                  PREV2WKS_D_DAILY_AVG: Option[Double],
                  PREV2WKS_C_DAILY_AVG: Option[Double],
                  D_SUM: Option[Double],
                  C_SUM: Option[Double],
                  YSTRD_D: Option[Double],
                  YSTRD_C: Option[Double],
                  ALERT_D: Option[Int],
                  ALERT_C: Option[Int],
                  PDT: Option[String],
                  STAMP: Option[String],
                  AM: Option[Double],
                  TAM: Option[Double],
                  TCUR: Option[String],
                  OPDT: Option[String],
                  ODSUM: Option[Double],
                  OCSUM: Option[Double],
                  TPDT: Option[String],
                  TDSUM: Option[Double],
                  TCSUM: Option[Double],
                  THPDT: Option[String],
                  THDSUM: Option[Double],
                  THCSUM: Option[Double],
                  FPDT: Option[String],
                  FDSUM: Option[Double],
                  FCSUM: Option[Double],
                  FVPDT: Option[String],
                  FVDSUM: Option[Double],
                  FVCSUM: Option[Double]
                )

  case class HistoricalRecord(
                               pdt: String,
                               d_sum: Double,
                               c_sum: Double,
                               d_cnt: Int,
                               c_cnt: Int,
                               stamp: Long
                             )

  val dwhAqConnectionFactory = new oracle.jms.AQjmsQueueConnectionFactory()
  dwhAqConnectionFactory.setJdbcURL(config.getString("oracledb.tns"))
  dwhAqConnectionFactory.setUsername(config.getString("oracledb.user"))
  dwhAqConnectionFactory.setPassword(config.getString("oracledb.pass"))

  def jmsSink() = JmsProducer.sink(JmsProducerSettings(system, dwhAqConnectionFactory)
    .withSessionCount(3)
    .withQueue(config.getString("oracledb.jmsdnq"))
  )

  private val avroSchema1 = RecordFormat[epd]
  private val avroSchema2 = RecordFormat[rwk]

  val inputFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:sss.S")
  val inputFormat1 = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss")
  val inputFormat2 = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm")
  val outputFormat = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.S'Z'")
  val outputFormat2 = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'")
  val outputFormat3 = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm'Z'")


  val backoffSettings = RestartSettings(
    minBackoff = 1.minute,
    maxBackoff = 15.minutes,
    randomFactor = 0.2
  ).withMaxRestarts(20, 1.hour)

  private def source(implicit kafkaConsumerAvroDeSettings: ConsumerSettings[String,AnyRef]) =
    RestartSource.withBackoff(backoffSettings) { () =>
      Consumer.committableSource(kafkaConsumerAvroDeSettings, Subscriptions.topics("table_country_rule_0"))
        .map { p =>
          val record = avroSchema1.from(p.record.value.asInstanceOf[GenericRecord])
          epd(record.TCOUNT, record.PDT, record.D_SUM, record.C_SUM, record.D_CNT, record.C_CNT, record.STAMP, record.AM, record.TAM, record.TCUR)
        }
        /*.map { t =>
          println(t)
          t
        }*/
        //.map(r => log.info(r);r)
        .groupedWithin(32, 500.milliseconds)
        .map { r => r.sortBy(_.STAMP).last }
        .groupBy(32, _.TCOUNT)
        .mergeSubstreams
    }

  /*private def source1 = {
    Source.tick(
    1.second,
    59.minutes,
      1
    )}
    .mapConcat{t =>
      List("USA","AFG","BGD","BLR","BIH","VEN","GNB","COD","EGY","ZWE","YEM","IND","IRQ","CMR","KEN","LBN","MLI","MMR","NER","PAK","RUS","THA","TUN","TUR","UKR","CAF","ETH","SSD","UZB","KGZ","CHN")
    }
    .flatMapMerge(10, span =>
      CassandraSource(s"SELECT tcount, pdt, d_sum, c_sum, d_cnt, c_cnt, stamp FROM raw_trn.country_rule where tcount=? limit 1", span)
        .map{row => (row.getString("tcount"), row.getLocalDate("pdt").toString, row.getDouble("d_sum"), row.getDouble("c_sum"), row.getInt("d_cnt"), row.getInt("c_cnt"), row.getInstant("stamp").toEpochMilli)}
    )
    .map { p =>
    epd(p._1, p._2, p._3, p._4, p._5, p._6, p._7)//System.currentTimeMillis())
    }*/


  private def flow = {
    Flow[epd]
      .map { r =>
        var j = "2024-03-19T16:02:10.797"
        Try {
          val j = outputFormat.format(inputFormat.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString))
        }
         match {
          case Success(res) => j = outputFormat.format(inputFormat.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString))
          case Failure(ex) => Try{val j = outputFormat2.format(inputFormat1.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString))
          }
            match {
            case Success(res) => j = outputFormat2.format(inputFormat1.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString))
            case Failure(ex) => j = outputFormat3.format(inputFormat2.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString))}
        }
        val e = epid(TCOUNT = r.TCOUNT,
          MNTH_D_SUM = 0.0,
          MNTH_C_SUM = 0.0,
          MNTH_D_AVG = 0.0,
          MNTH_C_AVG = 0.0,
          PREVMNTH_D_SUM = 0.0,
          PREVMNTH_C_SUM = 0.0,
          PREVMNTH_D_DAILY_AVG = 0.0,
          PREVMNTH_C_DAILY_AVG = 0.0,
          PREV2WKS_D_SUM = 0.0,
          PREV2WKS_C_SUM = 0.0,
          PREV2WKS_D_DAILY_AVG = 0.0,
          PREV2WKS_C_DAILY_AVG = 0.0,
          D_SUM = r.D_SUM,
          C_SUM = r.C_SUM,
          YSTRD_D = 0.0,
          YSTRD_C = 0.0,
          PDT = r.PDT,
          STAMP = j,
          AM = r.AM,
          TAM = r.TAM,
          TCUR = r.TCUR) //outputFormat.format(inputFormat.parse(ZonedDateTime.ofInstant(Instant.ofEpochMilli(r.STAMP), ZoneId.of("UTC")).toString)))
        val f = CassandraSource(s"select t, sd, ed from core_banking.dwh_periods where t in ('ystrd','prevmnth','perm1','prev2wks');")
          .map{row => (row.getString("t"), (row.getLocalDate("sd")), (row.getLocalDate("ed")))}
          .flatMapMerge(10, span =>
            CassandraSource(s"SELECT sum(d_sum) as d_sum, sum(c_sum) as c_sum, avg(d_sum) as d_avg, avg(c_sum) as c_avg FROM raw_trn.country_rule where tcount=? and pdt>=? and pdt<=?", r.TCOUNT, span._2, span._3)
              .map{row => (span._1, row.getDouble("d_sum"), row.getDouble("c_sum"), row.getDouble("d_avg"), row.getDouble("c_avg"))}
          )
          .map {rec =>
            rec._1 match {
              case "prevmnth" => e.PREVMNTH_D_SUM = rec._2
                e.PREVMNTH_C_SUM = rec._3
                e.PREVMNTH_D_DAILY_AVG = rec._4
                e.PREVMNTH_C_DAILY_AVG = rec._5
              case "prev2wks" => e.PREV2WKS_D_SUM = rec._2
                e.PREV2WKS_C_SUM = rec._3
                e.PREV2WKS_D_DAILY_AVG = rec._4
                e.PREV2WKS_C_DAILY_AVG = rec._5
              case "perm1" => e.MNTH_D_SUM = rec._2
                e.MNTH_C_SUM = rec._3
                e.MNTH_D_AVG = rec._4
                e.MNTH_C_AVG = rec._5
              case "ystrd" => e.YSTRD_D = rec._2
                e.YSTRD_C = rec._3
            }
            e
          }
          .runWith(Sink.seq)

        Try(Await.result(f, 5.seconds)) match {
          case Success(res) => res
          case Failure(ex) =>
            log.error(s"ERROR in ${this}: ${ex.getCause}")
            ex.printStackTrace
            None
        }
        //println(e)
        e
      }
  }

  private def flow1 = {
    Flow[epid]
      .map { cc => ToMap(cc) }
            /*.map { t =>
              println(s"to oracle ${t}")
              t}*/
      .map(JmsMapMessage(_).withHeader(JmsType("table_country_rule")))
  }

  private def flow2 =
    Flow[epid]
      .map { r =>
        var key = "XMP"
        Try {
          val key1 = r.TCOUNT + '@' + r.PDT
        }
        match {
          case Success(res) => key = r.TCOUNT + '@' + r.PDT
          case Failure(ex) => println("key")
        }
        //val ts = Timestamp.valueOf(r.STAMP)
        //println("to kafka: " + r)

        val e = ddt(TOD = LocalDate.now(),
          YSTRD = LocalDate.now().minusDays(1),
          OPDT = r.PDT,
          ODSUM = 0,
          OCSUM = 0,
          TPDT = r.PDT,
          TDSUM = 0,
          TCSUM = 0,
          THPDT = r.PDT,
          THDSUM = 0,
          THCSUM = 0,
          FPDT = r.PDT,
          FDSUM = 0,
          FCSUM = 0,
          FVPDT = r.PDT,
          FVDSUM = 0,
          FVCSUM = 0)

        val f = CassandraSource(s"select t, sd, ed from core_banking.dwh_periods where t in ('ystrd','tod');")
          .map{row => (row.getString("t"), (row.getLocalDate("sd")), (row.getLocalDate("ed")))}
          .map {rec =>
            rec._1 match {
              case "tod" => e.TOD = rec._2
              case "ystrd" => e.YSTRD = rec._2
            }
            e
          }
          .runWith(Sink.seq)

        Try(Await.result(f, 5.seconds)) match {
          case Success(res) => res
          case Failure(ex) =>
            log.error(s"ERROR in ${this}: ${ex.getCause}")
            ex.printStackTrace
            None
        }

        val t = CassandraSource(s"SELECT pdt, d_sum, c_sum FROM raw_trn.country_rule where tcount=? limit 5", r.TCOUNT)
          .map{row => (row.getLocalDate("pdt").toString, row.getDouble("d_sum"), row.getDouble("c_sum"))}
          .zipWithIndex
          .map { case (row, index) =>
            (index + 1, row._1, row._2, row._3)
          }
          .map { case (counter, pdt, d_sum, c_sum) =>
            counter match {
              case 1 => e.OPDT = pdt
                e.ODSUM = d_sum
                e.OCSUM = c_sum
              case 2 => e.TPDT = pdt
                e.TDSUM = d_sum
                e.TCSUM = c_sum
              case 3 => e.THPDT = pdt
                e.THDSUM = d_sum
                e.THCSUM = c_sum
              case 4 => e.FPDT = pdt
                e.FDSUM = d_sum
                e.FCSUM = c_sum
              case 5 => e.FVPDT = pdt
                e.FVDSUM = d_sum
                e.FVCSUM = c_sum
            }
            e
          }
          //.runWith(Sink.foreach(println))
          .runWith(Sink.seq)

        Try(Await.result(t, 5.seconds)) match {
          case Success(res) => res
          case Failure(ex) =>
            log.error(s"ERROR in ${this}: ${ex.getCause}")
            ex.printStackTrace
            None
        }

        //println(e)

        new ProducerRecord[String, AnyRef]("table_country_rule_2", key, avroSchema2.to(
          rwk(Some(r.TCOUNT),
            Some(r.MNTH_D_SUM),
            Some(r.MNTH_C_SUM),
            Some(r.MNTH_D_AVG),
            Some(r.MNTH_C_AVG),
            Some(r.PREVMNTH_D_SUM),
            Some(r.PREVMNTH_C_SUM),
            Some(r.PREVMNTH_D_DAILY_AVG),
            Some(r.PREVMNTH_C_DAILY_AVG),
            Some(r.PREV2WKS_D_SUM),
            Some(r.PREV2WKS_C_SUM),
            Some(r.PREV2WKS_D_DAILY_AVG),
            Some(r.PREV2WKS_C_DAILY_AVG),
            Some(r.D_SUM),
            Some(r.C_SUM),
            Some(r.YSTRD_D),
            Some(r.YSTRD_C),
            Some(if (((r.D_SUM / ChronoUnit.DAYS.between(e.YSTRD, e.TOD) - r.PREV2WKS_D_DAILY_AVG) / r.PREV2WKS_D_DAILY_AVG) > 0.1) 1 else 0),
            Some(if (((r.C_SUM / ChronoUnit.DAYS.between(e.YSTRD, e.TOD) - r.PREV2WKS_C_DAILY_AVG) / r.PREV2WKS_C_DAILY_AVG) > 0.1) 1 else 0),
            Some(r.PDT),
            Some(r.STAMP),
            Some(r.AM),
            Some(r.TAM),
            Some(r.TCUR),
            Some(e.OPDT),
            Some(e.ODSUM),
            Some(e.OCSUM),
            Some(e.TPDT),
            Some(e.TDSUM),
            Some(e.TCSUM),
            Some(e.THPDT),
            Some(e.THDSUM),
            Some(e.THCSUM),
            Some(e.FPDT),
            Some(e.FDSUM),
            Some(e.FCSUM),
            Some(e.FVPDT),
            Some(e.FVDSUM),
            Some(e.FVCSUM))
        ))
      }

  private def flow3 = {
    Flow[epid]
      .map { t =>
        val body = ToJson(t).toString()
        println("body: " + body)
        var uri = " "
        t.TCOUNT match {
          case "USA" => uri = config.getString("cntrs.usa")
          case "AFG" => uri = config.getString("cntrs.afg")
          case "BGD" => uri = config.getString("cntrs.bgd")
          case "BLR" => uri = config.getString("cntrs.blr")
          case "BIH" => uri = config.getString("cntrs.bih")
          case "VEN" => uri = config.getString("cntrs.ven")
          case "GNB" => uri = config.getString("cntrs.gnb")
          case "COD" => uri = config.getString("cntrs.cod")
          case "EGY" => uri = config.getString("cntrs.egy")
          case "ZWE" => uri = config.getString("cntrs.zwe")
          case "YEM" => uri = config.getString("cntrs.yem")
          case "IND" => uri = config.getString("cntrs.ind")
          case "IRQ" => uri = config.getString("cntrs.irq")
          case "CMR" => uri = config.getString("cntrs.cmr")
          case "KEN" => uri = config.getString("cntrs.ken")
          case "LBN" => uri = config.getString("cntrs.lbn")
          case "MLI" => uri = config.getString("cntrs.mli")
          case "MMR" => uri = config.getString("cntrs.mmr")
          case "NER" => uri = config.getString("cntrs.ner")
          case "PAK" => uri = config.getString("cntrs.pak")
          case "RUS" => uri = config.getString("cntrs.rus")
          case "THA" => uri = config.getString("cntrs.tha")
          case "TUN" => uri = config.getString("cntrs.tun")
          case "TUR" => uri = config.getString("cntrs.tur")
          case "UKR" => uri = config.getString("cntrs.ukr")
          case "CAF" => uri = config.getString("cntrs.caf")
          case "ETH" => uri = config.getString("cntrs.eth")
          case "SSD" => uri = config.getString("cntrs.ssd")
          case "UZB" => uri = config.getString("cntrs.uzb")
          case "KGZ" => uri = config.getString("cntrs.kgz")
          case "CHN" => uri = config.getString("cntrs.chn")
          case _ => uri = config.getString("cntrs.all")
        }

        val entity = HttpEntity(ContentTypes.`application/json`, body)
        val request = HttpRequest(method = HttpMethods.POST, uri = uri, entity = entity)
        val futureRes = Http().singleRequest(request, settings = settings)
        Try(Await.result(futureRes, 10.seconds)) match {
          case Success(res) => println(res)
          case Failure(ex) =>
            log.error(s"ERROR in ${this}: ${ex.getCause}")
            ex.printStackTrace
            None
        }

      }
      .to(Sink.ignore)
  }

  private val graph = RunnableGraph.fromGraph(GraphDSL.create() { implicit builder =>
    val bcast = builder.add(Broadcast[epid](2))

    source ~> flow ~> bcast.in
    bcast.out(0) ~> flow1 ~> jmsSink()
    bcast.out(1) ~> flow2 ~> producer
    //bcast.out(2) ~> flow3

    //source1 ~> flow ~> flow3
    ClosedShape
  })

  override def run() = {
    graph.withAttributes(ActorAttributes.supervisionStrategy(globalSupervisorException)).run()
  }

  //private val cs = Charset.forName("UTF-8")

  private def ToMap(cc: epid): Map[String, Any] =
    Map[String, Any]("TCOUNT" -> cc.TCOUNT,
      "MNTH_D_SUM" -> cc.MNTH_D_SUM,
      "MNTH_C_SUM" -> cc.MNTH_C_SUM,
      "MNTH_D_AVG" -> cc.MNTH_D_AVG,
      "MNTH_C_AVG" -> cc.MNTH_C_AVG,
      "PREVMNTH_D_SUM" -> cc.PREVMNTH_D_SUM,
      "PREVMNTH_C_SUM" -> cc.PREVMNTH_C_SUM,
      "PREVMNTH_D_DAILY_AVG" -> cc.PREVMNTH_D_DAILY_AVG,
      "PREVMNTH_C_DAILY_AVG" -> cc.PREVMNTH_C_DAILY_AVG,
      "PREV2WKS_D_SUM" -> cc.PREV2WKS_D_SUM,
      "PREV2WKS_C_SUM" -> cc.PREV2WKS_C_SUM,
      "PREV2WKS_D_DAILY_AVG" -> cc.PREV2WKS_D_DAILY_AVG,
      "PREV2WKS_C_DAILY_AVG" -> cc.PREV2WKS_C_DAILY_AVG,
      "D_SUM" -> cc.D_SUM,
      "C_SUM" -> cc.C_SUM,
      "YSTRD_D" -> cc.YSTRD_D,
      "YSTRD_C" -> cc.YSTRD_C,
      "PDT" -> cc.PDT,
      "STAMP" -> cc.STAMP)

  private def ToJson(cc: epid): JsValue = {
    //def b(a: String): Array[Byte] = a.getBytes(cs)
    val m = Array(Map(
      "mda" -> cc.MNTH_D_AVG.toJson,
      "mca" -> cc.MNTH_C_AVG.toJson,
      "ds" -> cc.D_SUM.toJson,
      "cs" -> cc.C_SUM.toJson,
      "st" -> cc.STAMP.toJson,
      "mda%" -> {if (cc.MNTH_D_AVG == 0) {0} else {cc.D_SUM/cc.MNTH_D_AVG}}.toJson,
      "mca%" -> {if (cc.MNTH_C_AVG == 0) {0} else {cc.C_SUM/cc.MNTH_C_AVG}}.toJson,
      "mns" -> (cc.D_SUM - cc.C_SUM).toJson)).toJson
    m
  }
}
