import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object SimilarPapersIndexEvaluation {
  import FullCorpusSimilarPapers.{Lookup, findNeighbors}
  import SimilarPapersLookup.Neighbor

  val MaxExactCorpus = 500000L

  case class LookupRow(
      max_bucket_size: Int,
      paper_id: String,
      indexed: Boolean,
      bucket_hits: Int,
      candidates: Int,
      skipped_buckets: Int,
      neighbors: Int,
      latency_ms: Double
  )

  def runLookups(index: LshIndex, queryIds: Seq[String], maxBucketSize: Int): (Seq[LookupRow], Seq[Neighbor]) = {
    val results = queryIds.map { paperId =>
      val start  = System.nanoTime()
      val query  = index.papers(Seq(paperId)).get(paperId)
      val lookup = query.map(findNeighbors(index, _, maxBucketSize, SimilarPapers.MaxNeighbors)).getOrElse(Lookup(Seq.empty, 0, 0, 0))
      val latencyMs = (System.nanoTime() - start) / 1e6

      val row = LookupRow(maxBucketSize, paperId, query.isDefined, lookup.bucketHits, lookup.candidates,
        lookup.skippedBuckets, lookup.neighbors.size, latencyMs)
      (row, lookup.neighbors)
    }
    (results.map(_._1), results.flatMap(_._2))
  }

  def lookupSummary(lookups: DataFrame): DataFrame =
    lookups
      .groupBy("max_bucket_size")
      .agg(
        count(lit(1)).alias("queries"),
        sum(when(col("indexed"), 1).otherwise(0)).alias("indexed_queries"),
        sum(when(col("neighbors") > 0, 1).otherwise(0)).alias("queries_with_neighbors"),
        avg("candidates").alias("mean_candidates"),
        percentile_approx(col("candidates"), array(lit(0.5), lit(0.9), lit(0.99)), lit(10000)).alias("candidates_p50_p90_p99"),
        max("candidates").alias("max_candidates"),
        avg("bucket_hits").alias("mean_bucket_hits"),
        sum(when(col("skipped_buckets") > 0, 1).otherwise(0)).alias("queries_with_skipped_buckets"),
        percentile_approx(col("latency_ms"), array(lit(0.5), lit(0.9), lit(0.99)), lit(10000)).alias("latency_ms_p50_p90_p99"),
        max("latency_ms").alias("max_latency_ms")
      )
      .orderBy("max_bucket_size")

  def exactTopMatches(queryIds: DataFrame, signatures: DataFrame): DataFrame = {
    val queryPapers = signatures.join(broadcast(queryIds.select("paper_id")), Seq("paper_id"), "left_semi")
    SimilarPapers.rankNeighbors(SimilarityEvaluation.exactPairs(queryPapers, signatures), SimilarPapers.MaxNeighbors)
  }

  def rankedLists(topMatches: DataFrame, listName: String): DataFrame =
    topMatches
      .groupBy("paper_id")
      .agg(sort_array(collect_list(struct(col("rank"), col("neighbor_id"), col("similarity")))).alias(listName))

  def compareWithReference(queryIds: DataFrame, reference: DataFrame, topMatches: DataFrame, source: String): DataFrame = {
    val recall = SimilarityEvaluation.paperRecall(queryIds, reference, topMatches)
      .withColumn("lsh_source", lit(source))
      .withColumn("hash_tables", lit(SimilarPapers.HashTables))
    val identicalLists = queryIds.select("paper_id")
      .join(rankedLists(reference, "reference_list"), Seq("paper_id"), "left")
      .join(rankedLists(topMatches, "index_list"), Seq("paper_id"), "left")
      .select(
        col("paper_id"),
        coalesce(col("reference_list") === col("index_list"), col("reference_list").isNull && col("index_list").isNull)
          .alias("identical_ranked_list")
      )
    val scoreMismatches = reference.select(col("paper_id"), col("neighbor_id"), col("similarity").alias("reference_similarity"))
      .join(topMatches.select("paper_id", "neighbor_id", "similarity"), Seq("paper_id", "neighbor_id"))
      .groupBy("paper_id")
      .agg(sum(when(col("similarity") =!= col("reference_similarity"), 1).otherwise(0)).alias("score_mismatches"))

    recall
      .join(identicalLists, Seq("paper_id"))
      .join(scoreMismatches, Seq("paper_id"), "left")
      .na.fill(0, Seq("score_mismatches"))
  }

  def comparisonSummary(comparisons: DataFrame): DataFrame =
    SimilarityEvaluation.summarizeRecall(comparisons)
      .join(
        comparisons.groupBy("lsh_source", "hash_tables").agg(
          sum(when(col("identical_ranked_list"), 1).otherwise(0)).alias("identical_ranked_lists"),
          sum("score_mismatches").alias("score_mismatches")
        ),
        Seq("lsh_source", "hash_tables"))
      .orderBy("lsh_source")

  def main(args: Array[String]): Unit = {
    val esUrl           = if (args.length > 0) args(0) else "http://localhost:9200"
    val indexName       = if (args.length > 1) args(1) else SimilarPapersIndex.DefaultIndexName
    val stagingPath     = if (args.length > 2) args(2) else s"data/results/similar_papers_index/$indexName"
    val outputPath      = if (args.length > 3) args(3) else s"$stagingPath/evaluation"
    val querySize       = if (args.length > 4) args(4) else "500"
    val caps            = if (args.length > 5) args(5).split(",").map(_.trim.toInt).toSeq else Seq(0, 2000)
    val exactPath       = if (args.length > 6) args(6) else "none"
    val precomputedPath = if (args.length > 7) args(7) else "none"
    require(caps.contains(0), "The caps must include 0 (no cap), the reference for the cap effect")

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("Similar papers: full-corpus index evaluation")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._

    try {
      val index      = EsLshIndex.open(new EsClient(esUrl), indexName)
      val signatures = spark.read.parquet(s"$stagingPath/signatures")
      require(exactPath != "compute" || index.indexedPapers <= MaxExactCorpus,
        s"The exact baseline compares each query with its whole archive. Index $indexName has ${index.indexedPapers} papers, " +
          s"more than $MaxExactCorpus. Run the exact benchmark on an index built from a sample instead")
      val queryIds =
        if (querySize == "all") signatures.select("paper_id", "archive")
        else SimilarPapers.samplePapers(signatures.select("paper_id", "archive"), querySize.toInt)._1
      queryIds.write.mode("overwrite").parquet(s"$outputPath/queries")
      val queries = spark.read.parquet(s"$outputPath/queries")
      val queryList = queries.select("paper_id").as[String].collect().sorted.toSeq
      println(s"Index $indexName: ${index.indexedPapers} papers. Queries: ${queryList.size}")

      caps.foreach { cap =>
        val (lookups, neighbors) = runLookups(index, queryList, cap)
        lookups.toDF().write.mode("overwrite").parquet(s"$outputPath/lookups/cap_$cap")
        neighbors.toDF().write.mode("overwrite").parquet(s"$outputPath/top_matches/cap_$cap")
        println(s"Lookups with max bucket size $cap (0 = no cap): done")
      }

      val lookups = caps.map(cap => spark.read.parquet(s"$outputPath/lookups/cap_$cap")).reduce(_ unionByName _)
      lookupSummary(lookups).coalesce(1).write.mode("overwrite").parquet(s"$outputPath/lookup_summary")

      def topMatches(cap: Int): DataFrame = spark.read.parquet(s"$outputPath/top_matches/cap_$cap")

      val capEffect = caps.filter(_ != 0).map(cap => compareWithReference(queries, topMatches(0), topMatches(cap), s"cap_${cap}_vs_no_cap"))

      val exactReference: Option[DataFrame] = exactPath match {
        case "none" => None
        case "compute" =>
          val (_, exactMs) = SimilarityEvaluation.timed(
            exactTopMatches(queries, signatures).write.mode("overwrite").parquet(s"$outputPath/exact_top_matches"))
          println(s"Exact Jaccard baseline (query x same-archive corpus): $exactMs ms")
          Some(spark.read.parquet(s"$outputPath/exact_top_matches"))
        case path => Some(spark.read.parquet(path).join(broadcast(queries.select("paper_id")), Seq("paper_id"), "left_semi"))
      }
      val versusExact = exactReference.toSeq.flatMap { exact =>
        caps.map(cap => compareWithReference(queries, exact, topMatches(cap), s"index_cap_${cap}_vs_exact"))
      }

      val versusPrecomputed =
        if (precomputedPath == "none") Seq.empty
        else {
          val precomputed = spark.read.parquet(precomputedPath).join(broadcast(queries.select("paper_id")), Seq("paper_id"), "left_semi")
          Seq(compareWithReference(queries, precomputed, topMatches(0), "index_cap_0_vs_precomputed"))
        }

      val comparisons = (capEffect ++ versusExact ++ versusPrecomputed).reduceOption(_ unionByName _)
      comparisons.foreach { all =>
        all.write.mode("overwrite").parquet(s"$outputPath/comparison_by_paper")
        comparisonSummary(spark.read.parquet(s"$outputPath/comparison_by_paper"))
          .coalesce(1).write.mode("overwrite").parquet(s"$outputPath/comparison_summary")
      }

      println("\n===== LOOKUPS (in-process, same code as /similar) =====")
      spark.read.parquet(s"$outputPath/lookup_summary").show(truncate = false)
      if (comparisons.isDefined) {
        println("===== RECALL@5 AND RANK AGREEMENT =====")
        spark.read.parquet(s"$outputPath/comparison_summary").show(truncate = false)
      }
      println(s"Saved evaluation to $outputPath")
    } finally {
      spark.stop()
    }
  }
}
