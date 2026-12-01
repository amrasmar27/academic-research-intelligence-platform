import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

// Loads the clean papers (Parquet or JSON lines) into the Elasticsearch "papers" index.
// Usage: LoadPapers <input path> [esUrl] [index] [batchSize] [parallelism]
// Example: LoadPapers data/clean_data http://localhost:9200 papers 2000 4
object LoadPapers {

  // The fields we send to Elasticsearch (same as papers_mapping.json)
  private val ContractFields = Seq(
    "id", "title", "abstract", "authors", "authors_list", "categories",
    "primary_category", "archive", "submitted_at", "year", "update_date",
    "doi", "versions", "source"
  )

  private def newClient(): HttpClient =
    HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build()

  // Sends one HTTP request and returns (status code, response body)
  private def call(client: HttpClient, method: String, url: String,
                   body: String = "", contentType: String = "application/json"): (Int, String) = {
    val publisher =
      if (body.isEmpty) HttpRequest.BodyPublishers.noBody()
      else HttpRequest.BodyPublishers.ofString(body)
    val request = HttpRequest.newBuilder()
      .uri(URI.create(url))
      .timeout(Duration.ofSeconds(120))
      .header("Content-Type", contentType)
      .method(method, publisher)
      .build()
    val response = client.send(request, HttpResponse.BodyHandlers.ofString())
    (response.statusCode(), response.body())
  }

  private def jsonEscape(s: String): String =
    s.replace("\\", "\\\\").replace("\"", "\\\"")

  // Sends one bulk request, retries up to 3 times, and fails if Elasticsearch reports errors
  private def sendBulk(client: HttpClient, esUrl: String, body: String): Unit = {
    var attempt = 1
    var done = false
    while (!done) {
      try {
        val (status, response) = call(client, "POST", s"$esUrl/_bulk", body, "application/x-ndjson")
        if (status == 200 && response.contains("\"errors\":false")) {
          done = true
        } else {
          throw new RuntimeException(s"Bulk request failed (HTTP $status): ${response.take(600)}")
        }
      } catch {
        case e: Exception =>
          if (attempt >= 3) throw e
          println(s"Bulk attempt $attempt failed, retrying: ${String.valueOf(e.getMessage).take(200)}")
          Thread.sleep(2000L * attempt)
          attempt += 1
      }
    }
  }

  def main(args: Array[String]): Unit = {
    if (args.isEmpty) {
      println("Usage: LoadPapers <input path> [esUrl] [index] [batchSize] [parallelism]")
      sys.exit(1)
    }
    val inputPath   = args(0)
    val esUrl       = if (args.length > 1) args(1) else "http://localhost:9200"
    val index       = if (args.length > 2) args(2) else "papers"
    val batchSize   = if (args.length > 3) args(3).toInt else 2000
    val parallelism = if (args.length > 4) args(4).toInt else 4

    val spark = SparkSession.builder()
      .appName("Load papers into Elasticsearch")
      .master("local[*]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val client = newClient()

    // 1. Create the index from the mapping file if it does not exist yet
    val (headStatus, _) = call(client, "HEAD", s"$esUrl/$index")
    if (headStatus == 404) {
      val mapping = scala.io.Source
        .fromResource("elasticsearch/papers_mapping.json")(scala.io.Codec.UTF8)
        .mkString
      val (code, reply) = call(client, "PUT", s"$esUrl/$index", mapping)
      if (code != 200) throw new RuntimeException(s"Could not create index (HTTP $code): $reply")
      println(s"Created index '$index' from papers_mapping.json")
    } else {
      println(s"Index '$index' already exists, documents with the same id will be overwritten")
    }

    // 2. Read the input data
    val raw =
      if (inputPath.endsWith(".json") || inputPath.endsWith(".jsonl")) spark.read.json(inputPath)
      else spark.read.parquet(inputPath)
    val withSource0 =
      if (raw.columns.contains("source")) raw else raw.withColumn("source", lit("batch"))

    // The clean data has no "year" and "archive" columns, so we create them
    // year = first_submission_year, archive = first part of primary_category (cs.AI -> cs)
    val withYear =
      if (!withSource0.columns.contains("year") && withSource0.columns.contains("first_submission_year"))
        withSource0.withColumn("year", col("first_submission_year"))
      else withSource0
    val withSource =
      if (!withYear.columns.contains("archive") && withYear.columns.contains("primary_category"))
        withYear.withColumn("archive", split(col("primary_category"), "\\.").getItem(0))
      else withYear

    // Keep only the fields that exist in the input and in our list
    val fields = ContractFields.filter(c => withSource.columns.contains(c))
    require(fields.contains("id"), "The input must have an 'id' column")
    println(s"Fields sent to Elasticsearch: ${fields.mkString(", ")}")
    val notFound = ContractFields.filterNot(c => fields.contains(c))
    if (notFound.nonEmpty) println(s"Fields missing from the input (skipped): ${notFound.mkString(", ")}")

    // Each paper becomes one JSON string
    val docs = withSource
      .select(col("id"), to_json(struct(fields.map(c => col(c)): _*)).alias("json"))
      .filter(col("id").isNotNull)
      .coalesce(parallelism)

    // 3. Turn off refresh while loading (faster), turn it on again at the end
    call(client, "PUT", s"$esUrl/$index/_settings", """{"index":{"refresh_interval":"-1"}}""")
    val sent = spark.sparkContext.longAccumulator("docs sent")
    val started = System.currentTimeMillis()

    try {
      docs.rdd.foreachPartition { rows =>
        val partClient = newClient()
        val body = new StringBuilder
        var count = 0

        // Sends the current batch to Elasticsearch
        def flush(): Unit = {
          if (count > 0) {
            sendBulk(partClient, esUrl, body.toString)
            sent.add(count.toLong)
            body.clear()
            count = 0
          }
        }

        // Bulk format: one action line, then the document line. The paper id is the document id.
        rows.foreach { row =>
          val id = row.getString(0)
          body.append("{\"index\":{\"_index\":\"").append(index)
            .append("\",\"_id\":\"").append(jsonEscape(id)).append("\"}}\n")
          body.append(row.getString(1)).append('\n')
          count += 1
          if (count >= batchSize) flush()
        }
        flush()
      }
    } finally {
      call(client, "PUT", s"$esUrl/$index/_settings", """{"index":{"refresh_interval":"1s"}}""")
      call(client, "POST", s"$esUrl/$index/_refresh")
    }

    // 4. Print the result
    val seconds = (System.currentTimeMillis() - started) / 1000.0
    val (_, countReply) = call(client, "GET", s"$esUrl/$index/_count")
    println()
    println(s"Documents sent:  ${sent.value}")
    println(f"Time:            $seconds%.1f seconds")
    println(s"Elasticsearch _count: $countReply")

    spark.stop()
  }
}
