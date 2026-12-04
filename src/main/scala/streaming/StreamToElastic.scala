package streaming

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json, struct, to_json}
import org.apache.spark.sql.types._

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

object StreamToElastic {

  private val EsUrl = "http://localhost:9200"
  private val Index = "papers"
  private val client = HttpClient.newHttpClient()

  private def escape(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"")

  // Sends one micro-batch to Elasticsearch. _id = paper id, so a repeated paper replaces the old one (upsert).
  private def sendToElastic(batchDF: DataFrame, batchId: Long): Unit = {
    val rows = batchDF
      .filter(col("id").isNotNull)
      .select(col("id"), to_json(struct(col("*"))).as("doc"))
      .collect()

    if (rows.nonEmpty) {
      val body = rows.map { r =>
        s"""{"index":{"_index":"$Index","_id":"${escape(r.getString(0))}"}}""" + "\n" + r.getString(1) + "\n"
      }.mkString

      val request = HttpRequest.newBuilder()
        .uri(URI.create(s"$EsUrl/_bulk?refresh=true"))
        .header("Content-Type", "application/x-ndjson")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()

      val response = client.send(request, HttpResponse.BodyHandlers.ofString())
      if (response.statusCode() != 200 || response.body().contains("\"errors\":true")) {
        throw new RuntimeException(s"Elasticsearch bulk failed: ${response.statusCode()} ${response.body()}")
      }
      // ES answers "created" for a new paper and "updated" for one that already existed
      val created = response.body().split("\"result\":\"created\"", -1).length - 1
      val updated = response.body().split("\"result\":\"updated\"", -1).length - 1
      println(s"Batch $batchId: sent ${rows.length} rows to $Index (created=$created, updated=$updated)")
    }
  }

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("StreamToElastic")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(new PipelineMetrics("stream-papers"))

    // 1) Read from Kafka
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "papers.raw")
      .option("startingOffsets", "earliest")
      .load()

    // 2) Bytes to JSON text
    val text = raw.selectExpr("CAST(value AS STRING) AS json")

    // 3) Expected shape (the full record contract sent by the producer)
    val versionType = new StructType()
      .add("version", StringType)
      .add("created", StringType)

    val schema = new StructType()
      .add("id", StringType)
      .add("title", StringType)
      .add("abstract", StringType)
      .add("authors", StringType)
      .add("authors_list", ArrayType(StringType))
      .add("categories", ArrayType(StringType))
      .add("primary_category", StringType)
      .add("archive", StringType)
      .add("submitted_at", StringType)
      .add("year", IntegerType)
      .add("update_date", StringType)
      .add("doi", StringType)
      .add("versions", ArrayType(versionType))
      .add("source", StringType)

    // 4) Parse into columns
    val parsed = text.select(from_json(col("json"), schema).as("data")).select("data.*")

    // 5) Send every batch to Elasticsearch
    val query = parsed.writeStream
      .foreachBatch { (batchDF: DataFrame, batchId: Long) => sendToElastic(batchDF, batchId) }
      .option("checkpointLocation", "checkpoints/stream-papers")
      .start()

    query.awaitTermination()
  }
}


