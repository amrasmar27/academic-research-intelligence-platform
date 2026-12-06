package streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json, to_timestamp, window}
import org.apache.spark.sql.types._
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import java.util.Properties
import scala.collection.mutable

object StreamWindows {

  private val Factor = 2.0
  private val MinCount = 20

  // category -> average weekly papers (from Amr's batch job)
  private var baseline: Map[String, Double] = Map()

  private def isAlert(category: String, count: Long): Boolean = {
    val avg = baseline.getOrElse(category, Double.MaxValue)
    count >= MinCount && count > Factor * avg
  }

  private val http = HttpClient.newHttpClient()

  private val props = new Properties()
  props.put("bootstrap.servers", "localhost:9092")
  props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer")
  props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer")
  private val producer = new KafkaProducer[String, String](props)
  private val alerted = mutable.Set[String]()

  private def saveAlert(category: String, weekStart: String, count: Long): Unit = {
    val id = s"${category}_$weekStart".replace(" ", "_")
    val json = s"""{"category":"$category","week_start":"$weekStart","count":$count}"""
    val request = HttpRequest.newBuilder(URI.create("http://localhost:9200/alerts/_doc/" + id))
      .header("Content-Type", "application/json")
      .PUT(HttpRequest.BodyPublishers.ofString(json))
      .build()
    http.send(request, HttpResponse.BodyHandlers.ofString())

    if (alerted.add(id)) producer.send(new ProducerRecord("papers.alerts", id, json))
  }

  private def checkAlerts(batchDF: DataFrame): Unit = {
    val rows = batchDF
      .select(col("window.start").cast("string"), col("primary_category"), col("count"))
      .collect()

    rows.foreach { r =>
      val weekStart = r.getString(0)
      val category = r.getString(1)
      val count = r.getLong(2)

      if (category != null && isAlert(category, count)) {
        println(s"ALERT: $category, week $weekStart, count=$count")
        saveAlert(category, weekStart, count)
      }
    }
  }

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("StreamWindows")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.streams.addListener(new PipelineMetrics("stream-windows"))

    baseline = spark.read.parquet("data/results/weekly_baseline")
      .collect()
      .map(r => r.getString(0) -> r.getDouble(1))
      .toMap

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "papers.raw")
      .option("startingOffsets", "earliest")
      .load()

    val text = raw.selectExpr("CAST(value AS STRING) AS json")

    val schema = new StructType()
      .add("id", StringType)
      .add("title", StringType)
      .add("primary_category", StringType)
      .add("submitted_at", StringType)

    val parsed = text.select(from_json(col("json"), schema).as("data")).select("data.*")

    val withTime = parsed.withColumn("submitted", to_timestamp(col("submitted_at")))

    val weekly = withTime
      .withWatermark("submitted", "2 days")
      .groupBy(window(col("submitted"), "7 days", "7 days", "4 days"), col("primary_category"))
      .count()

    val query = weekly.writeStream
      .outputMode("update")
      .foreachBatch { (batchDF: DataFrame, batchId: Long) => checkAlerts(batchDF) }
      .option("checkpointLocation", "checkpoints/stream-windows-alerts")
      .start()

    query.awaitTermination()
  }
}