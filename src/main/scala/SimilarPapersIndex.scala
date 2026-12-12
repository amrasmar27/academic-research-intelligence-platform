import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._

object SimilarPapersIndex {
  import Json._
  import SimilarityEvaluation.{StageTiming, timed}

  val DefaultIndexName = "similar_papers_lsh"
  val PapersSuffix     = "_papers"
  val BucketsSuffix    = "_buckets"
  val SkewCaps         = Seq(0, 200, 500, 1000, 2000, 5000)
  private val MaxBulkChars = 8 * 1024 * 1024

  def papersIndex(indexName: String): String  = indexName + PapersSuffix
  def bucketsIndex(indexName: String): String = indexName + BucketsSuffix

  def hashConfig: ObjectNode =
    obj(
      "num_features"     -> num(SimilarPapers.ShingleFeatures),
      "hash_tables"      -> num(SimilarPapers.HashTables),
      "seed"             -> num(SimilarPapers.LshSeed),
      "binary"           -> bool(true),
      "token_pattern"    -> txt(SimilarPapers.TokenPattern),
      "min_token_length" -> num(SimilarPapers.MinTokenLength),
      "stop_words"       -> txt("StopWordsRemover default English list"),
      "shingle_size"     -> num(SimilarPapers.ShingleSize),
      "archive_rule"     -> txt("substring_index(primary_category, '.', 1)"),
      "spark_version"    -> txt(org.apache.spark.SPARK_VERSION)
    )

  def normalized(node: JsonNode): JsonNode = mapper.readTree(mapper.writeValueAsString(node))

  def buildConfig(inputPath: String, sampleSize: String): JsonNode =
    normalized(obj(
      "source"      -> txt(new java.io.File(inputPath).getAbsolutePath.replace('\\', '/')),
      "sample_size" -> txt(sampleSize),
      "hash_config" -> hashConfig
    ))

  def readPapers(spark: SparkSession, inputPath: String): DataFrame =
    if (inputPath.endsWith(".json") || inputPath.endsWith(".jsonl")) spark.read.json(inputPath)
    else spark.read.parquet(inputPath)

  def selectPapers(allPapers: DataFrame, sampleSize: String): (DataFrame, Long) =
    if (sampleSize == "all") (allPapers, allPapers.count())
    else SimilarPapers.samplePapers(allPapers, sampleSize.toInt)

  def paperSignatures(papers: DataFrame): DataFrame = {
    val shingleSets = SimilarPapers.buildShingleSets(papers.filter(col("paper_id").isNotNull && col("archive").isNotNull))
    SimilarPapers.minHashSignatures(shingleSets)
  }

  def excludedPapers(papers: DataFrame, signatures: DataFrame): DataFrame =
    papers
      .select("paper_id", "archive")
      .join(signatures.select("paper_id"), Seq("paper_id"), "left_anti")
      .withColumn("reason",
        when(col("paper_id").isNull, "no paper id")
          .when(col("archive").isNull, "no archive")
          .otherwise("no usable shingles"))

  def lshBuckets(signatures: DataFrame): DataFrame =
    SimilarPapers.signatureEntries(signatures)
      .groupBy("archive", "hash_table", "bucket")
      .agg(
        count(lit(1)).cast("int").alias("size"),
        sort_array(collect_list("paper_id")).alias("paper_ids")
      )
      .withColumn("bucket_key", concat_ws("|", col("archive"), col("hash_table"), col("bucket")))

  def bucketSkew(buckets: DataFrame): DataFrame =
    buckets.agg(
      count(lit(1)).alias("buckets"),
      sum(when(col("size") === 1, 1).otherwise(0)).alias("singleton_buckets"),
      sum(when(col("size") >= 2, 1).otherwise(0)).alias("shared_buckets"),
      max("size").alias("largest_bucket"),
      percentile_approx(when(col("size") >= 2, col("size")), array(lit(0.5), lit(0.9), lit(0.99), lit(0.999)), lit(10000))
        .alias("shared_size_p50_p90_p99_p999"),
      sum(col("size").cast("long") * (col("size") - 1)).alias("bucket_hits_total")
    )

  def candidateLoad(signatures: DataFrame, buckets: DataFrame, caps: Seq[Int]): DataFrame = {
    val paperBucketSizes = SimilarPapers.signatureEntries(signatures)
      .join(buckets.select("archive", "hash_table", "bucket", "size"), Seq("archive", "hash_table", "bucket"))
      .groupBy("paper_id")
      .agg(collect_list("size").alias("bucket_sizes"))

    val cappedLoads = caps.map { cap =>
      val keptSizes =
        if (cap == 0) col("bucket_sizes")
        else filter(col("bucket_sizes"), bucketSize => bucketSize <= cap)
      struct(
        lit(cap).alias("max_bucket_size"),
        aggregate(keptSizes, lit(0L), (bucketHits, bucketSize) => bucketHits + bucketSize - 1).alias("bucket_hits"),
        (size(col("bucket_sizes")) - size(keptSizes)).alias("skipped_buckets")
      )
    }

    paperBucketSizes
      .select(explode(array(cappedLoads: _*)).alias("load"))
      .select("load.*")
      .groupBy("max_bucket_size")
      .agg(
        count(lit(1)).alias("papers"),
        avg("bucket_hits").alias("mean_bucket_hits"),
        percentile_approx(col("bucket_hits"), array(lit(0.5), lit(0.9), lit(0.99)), lit(10000)).alias("bucket_hits_p50_p90_p99"),
        max("bucket_hits").alias("max_bucket_hits"),
        sum(when(col("skipped_buckets") > 0, 1).otherwise(0)).alias("papers_with_skipped_buckets"),
        sum(when(col("bucket_hits") === 0, 1).otherwise(0)).alias("papers_without_bucket_hits")
      )
      .orderBy("max_bucket_size")
  }

  def paperDocs(signatures: DataFrame): DataFrame =
    signatures.select(
      col("paper_id").alias("doc_id"),
      to_json(struct(col("paper_id"), col("archive"), col("signature"), col("shingles"))).alias("json")
    )

  def bucketDocs(buckets: DataFrame): DataFrame =
    buckets
      .filter(col("size") >= 2)
      .select(
        col("bucket_key").alias("doc_id"),
        to_json(struct(col("bucket_key"), col("archive"), col("hash_table"), col("bucket"), col("size"), col("paper_ids")))
          .alias("json")
      )

  def indexMeta(config: JsonNode, status: String, counts: ObjectNode): ObjectNode =
    obj("status" -> txt(status), "build_config" -> config, "counts" -> counts)

  def storedMeta(es: EsClient, index: String): JsonNode =
    es.request("GET", s"/$index/_mapping").path(index).path("mappings").path("_meta")

  def createOrResume(es: EsClient, index: String, mappingResource: String, config: JsonNode): Unit = {
    val (headStatus, _) = LoadPapers.call(LoadPapers.newClient(), "HEAD", es.url + "/" + index)
    if (headStatus == 404) {
      val mapping = scala.io.Source.fromResource(mappingResource)(scala.io.Codec.UTF8).mkString
      val body = mapper.readTree(mapping).asInstanceOf[ObjectNode]
      body.get("mappings").asInstanceOf[ObjectNode].set[JsonNode]("_meta", indexMeta(config, "building", obj()))
      es.request("PUT", s"/$index", Some(body))
      println(s"Created index '$index'")
    } else {
      val meta = storedMeta(es, index)
      require(meta.path("status").asText() == "building" && meta.path("build_config") == config,
        s"Index '$index' already exists (status '${meta.path("status").asText()}') or was built with other settings. " +
          "Use a new index name, or delete the old index first.")
      println(s"Resuming index '$index': same build settings, documents with the same id are overwritten")
      es.request("PUT", s"/$index/_settings", Some(obj("index" -> obj("refresh_interval" -> txt("-1")))))
    }
  }

  def bulkWrite(docs: DataFrame, esUrl: String, index: String, batchSize: Int, parallelism: Int): Long = {
    val sent = docs.sparkSession.sparkContext.longAccumulator(s"$index documents sent")

    docs.coalesce(parallelism).rdd.foreachPartition { rows: Iterator[Row] =>
      val client = LoadPapers.newClient()
      val body = new StringBuilder
      var count = 0

      def flush(): Unit =
        if (count > 0) {
          LoadPapers.sendBulk(client, esUrl, body.toString)
          sent.add(count.toLong)
          body.clear()
          count = 0
        }

      rows.foreach { row =>
        body.append("{\"index\":{\"_index\":\"").append(index)
          .append("\",\"_id\":\"").append(LoadPapers.jsonEscape(row.getString(0))).append("\"}}\n")
        body.append(row.getString(1)).append('\n')
        count += 1
        if (count >= batchSize || body.length >= MaxBulkChars) flush()
      }
      flush()
    }
    sent.value
  }

  def finishIndex(es: EsClient, index: String, config: JsonNode, counts: ObjectNode, expectedDocs: Long): Long = {
    es.request("PUT", s"/$index/_settings", Some(obj("index" -> obj("refresh_interval" -> txt("1s")))))
    es.request("POST", s"/$index/_refresh")
    val indexedDocs = es.request("GET", s"/$index/_count").path("count").asLong()
    require(indexedDocs == expectedDocs, s"Index '$index' has $indexedDocs documents, expected $expectedDocs")
    es.request("PUT", s"/$index/_mapping", Some(obj("_meta" -> indexMeta(config, "complete", counts))))
    es.request("GET", s"/$index/_stats/store").path("_all").path("primaries").path("store").path("size_in_bytes").asLong()
  }

  def main(args: Array[String]): Unit = {
    val inputPath   = if (args.length > 0) args(0) else "data/clean_data"
    val esUrl       = if (args.length > 1) args(1) else "http://localhost:9200"
    val indexName   = if (args.length > 2) args(2) else DefaultIndexName
    val sampleSize  = if (args.length > 3) args(3) else "all"
    val stagingPath = if (args.length > 4) args(4) else s"data/results/similar_papers_index/$indexName"
    val batchSize   = if (args.length > 5) args(5).toInt else 1000
    val parallelism = if (args.length > 6) args(6).toInt else 4
    require(sampleSize == "all" || sampleSize.toInt > 0, "Sample size must be 'all' or a positive number")

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("Similar papers: full-corpus MinHash index")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._

    val es             = new EsClient(esUrl)
    val config         = buildConfig(inputPath, sampleSize)
    val signaturesPath = s"$stagingPath/signatures"
    val bucketsPath    = s"$stagingPath/buckets"

    try {
      createOrResume(es, papersIndex(indexName), "elasticsearch/similar_papers_lsh_papers_mapping.json", config)
      createOrResume(es, bucketsIndex(indexName), "elasticsearch/similar_papers_lsh_buckets_mapping.json", config)

      val (papers, inputCount) = selectPapers(SimilarPapers.paperTexts(readPapers(spark, inputPath)), sampleSize)
      println(s"Input papers: $inputCount")

      val (_, signaturesMs) = timed(paperSignatures(papers).write.mode("overwrite").parquet(signaturesPath))
      val signatures   = spark.read.parquet(signaturesPath)
      val indexedCount = signatures.count()
      println(s"Papers with usable shingles (indexed): $indexedCount")

      val (_, excludedMs) = timed(excludedPapers(papers, signatures).write.mode("overwrite").parquet(s"$stagingPath/excluded_papers"))
      val excluded = spark.read.parquet(s"$stagingPath/excluded_papers").groupBy("reason").count().collect()
      val excludedSummary = excluded.map(r => s"${r.getString(0)}: ${r.getLong(1)}").mkString(", ")
      println(s"Excluded papers: ${if (excluded.isEmpty) "none" else excludedSummary}")

      val (_, bucketsMs) = timed(lshBuckets(signatures).write.mode("overwrite").parquet(bucketsPath))
      val buckets = spark.read.parquet(bucketsPath)

      val (skew, skewMs) = timed {
        bucketSkew(buckets).coalesce(1).write.mode("overwrite").parquet(s"$stagingPath/bucket_skew")
        buckets.orderBy(desc("size"), asc("bucket_key")).limit(20).select("archive", "hash_table", "bucket", "size")
          .coalesce(1).write.mode("overwrite").parquet(s"$stagingPath/largest_buckets")
        candidateLoad(signatures, buckets, SkewCaps).coalesce(1).write.mode("overwrite").parquet(s"$stagingPath/candidate_load")
        spark.read.parquet(s"$stagingPath/bucket_skew").first()
      }
      val sharedBuckets = skew.getAs[Long]("shared_buckets")

      println("\n===== BUCKET SKEW =====")
      spark.read.parquet(s"$stagingPath/bucket_skew").show(truncate = false)
      spark.read.parquet(s"$stagingPath/largest_buckets").show(truncate = false)
      println("===== BUCKET HITS PER PAPER (duplicates across tables included, self excluded) =====")
      spark.read.parquet(s"$stagingPath/candidate_load").show(truncate = false)

      val counts = obj(
        "input_papers"    -> num(inputCount),
        "indexed_papers"  -> num(indexedCount),
        "excluded_papers" -> num(inputCount - indexedCount),
        "shared_buckets"  -> num(sharedBuckets)
      )

      val (papersSent, papersMs) = timed(bulkWrite(paperDocs(signatures), esUrl, papersIndex(indexName), batchSize, parallelism))
      val (bucketsSent, bucketDocsMs) = timed(bulkWrite(bucketDocs(buckets), esUrl, bucketsIndex(indexName), batchSize, parallelism))

      val papersBytes  = finishIndex(es, papersIndex(indexName), config, counts, indexedCount)
      val bucketsBytes = finishIndex(es, bucketsIndex(indexName), config, counts, sharedBuckets)

      val stageTimings = Seq(
        StageTiming("signatures", "read, sample, tokenize, shingle, HashingTF, MinHash, write Parquet", signaturesMs),
        StageTiming("excluded_papers", "papers without a signature, with the reason", excludedMs),
        StageTiming("buckets", "group signature entries by archive, hash table and bucket", bucketsMs),
        StageTiming("skew_stats", "bucket sizes and bucket hits per paper for each cap", skewMs),
        StageTiming("es_papers", s"bulk write $papersSent paper documents", papersMs),
        StageTiming("es_buckets", s"bulk write $bucketsSent shared bucket documents", bucketDocsMs)
      )
      stageTimings.toDF().coalesce(1).write.mode("overwrite").parquet(s"$stagingPath/stage_timings")

      println("\n===== STAGE TIMINGS (ms) =====")
      stageTimings.foreach(t => println(f"${t.stage}%-16s ${t.runtime_ms}%10d  ${t.covers}"))
      println(f"\nIndex ${papersIndex(indexName)}: $indexedCount documents, ${papersBytes / 1048576.0}%.1f MB")
      println(f"Index ${bucketsIndex(indexName)}: $sharedBuckets documents, ${bucketsBytes / 1048576.0}%.1f MB")
      println(s"Build report saved to $stagingPath")
    } finally {
      spark.stop()
    }
  }
}
