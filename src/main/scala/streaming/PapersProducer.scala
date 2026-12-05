package streaming
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, lit, max, split, struct, to_json}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerRecord}
import org.apache.kafka.common.serialization.StringSerializer
import scala.jdk.CollectionConverters._

import java.sql.Timestamp
import java.util.Properties
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object PapersProducer {
  private val DataPath = "data/clean_data"
  private val BootstrapServers = "localhost:9092"
  private val Topic = "papers.raw"
  private val CheckpointPath = "data/stream_checkpoint.txt"

  def main(args: Array[String]): Unit = {
    // Read the sending rate from command-line arguments
    val rateIndex = args.indexOf("--rate")
    val rate =
      if (rateIndex >= 0 && rateIndex + 1 < args.length)
        args(rateIndex + 1).toInt
      else
        10
    require(rate > 0, "Rate must be greater than zero")

    val spark = SparkSession.builder()
      .appName("PapersProducer")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val properties = new Properties()
    properties.put("bootstrap.servers", BootstrapServers)
    properties.put("key.serializer", classOf[StringSerializer].getName) // from string to bytes, cuz kafka store only bytes
    properties.put("value.serializer", classOf[StringSerializer].getName)
    properties.put("acks", "all") // 0 no wait , 1 just leader , all : all replicas but we have only 1 replica, so its like 1.
    properties.put("enable.idempotence", "true")

    val producer = new KafkaProducer[String, String](properties)

    try {
      // 1. Read cleaned Parquet data
      val df = spark.read.parquet(DataPath)

      val checkpointFile = Paths.get(CheckpointPath)
      Files.createDirectories(checkpointFile.getParent)

      val checkpoint =
        if (Files.exists(checkpointFile)) {
          val lines = Files.readAllLines(checkpointFile, StandardCharsets.UTF_8)
          if (lines.size() >= 2) {
            Some((Timestamp.valueOf(lines.get(0)), lines.get(1)))
          } else {
            None
          }
        } else {
          None
        }

      // 2. Calculate the cutoff date
      val newestDate = df
        .agg(max(col("submitted_at")))
        .first()
        .getTimestamp(0)

      val cutoff = Timestamp.valueOf(
        newestDate.toLocalDateTime.minusMonths(12) // LocalDateTime: so we can use minusMonths(12)
      )
      println(s"Streaming cutoff date: $cutoff")

      // 3. Prepare the shared project fields
      val prepared = df
        .withColumn(
          "archive",
          split(col("primary_category"), "\\.").getItem(0)
        )
        .withColumn("year", col("first_submission_year"))
        .withColumn("source", lit("stream"))

      val payloadColumns = Seq(
        "id",
        "title",
        "abstract",
        "authors",
        "authors_list",
        "categories",
        "primary_category",
        "archive",
        "submitted_at",
        "year",
        "update_date",
        "doi",
        "versions",
        "source"
      )

      // 4. Select Streaming papers and sort them
      val streaming = prepared
        .filter(col("submitted_at") >= lit(cutoff))
        .filter(col("id").isNotNull)
        .select(
          (payloadColumns.map(name => col(name)) :+
            to_json(struct(payloadColumns.map(name => col(name)): _*)).as("json")): _*
        )
        .orderBy(col("submitted_at").asc, col("id").asc)

      val remaining = checkpoint match {
        case Some((lastDate, lastId)) =>
          streaming.filter(
            (col("submitted_at") > lit(lastDate)) ||
              (
                (col("submitted_at") === lit(lastDate)) &&
                  (col("id") > lit(lastId))
                )
          )
        case None => streaming
      }

      // 5. Send papers to Kafka
      val iterator = remaining.toLocalIterator()
      val intervalNanos = 1000000000L / rate // 1000000000L = 1 Second
      var nextSendAt = System.nanoTime()
      var sent = 0L // number of paper sent
      println(s"Starting Producer at $rate papers per second...")

      while (iterator.hasNext) {
        val row = iterator.next()
        val remaining = nextSendAt - System.nanoTime()
        if (remaining > 0) {
          Thread.sleep(
            remaining / 1000000L,
            (remaining % 1000000L).toInt
          )
        }

        val id = row.getAs[String]("id")
        val json = row.getAs[String]("json")

        val record = new ProducerRecord[String, String](
          Topic, id, json
        )

        producer.send(record).get()

        val submittedAt = row.getAs[Timestamp]("submitted_at")

        Files.write(
          checkpointFile,
          Seq(submittedAt.toString, id).asJava,
          StandardCharsets.UTF_8
        )

        sent += 1
        nextSendAt = System.nanoTime() + intervalNanos

        if (sent % 1000 == 0) {
          println(s"Sent $sent papers...")
        }
      }

      producer.flush() // to make sure all stuck messages sent
      println(s"Producer finished. Total papers sent: $sent")

    }
    finally {
      producer.close()
      spark.stop()
    }
  }
}
