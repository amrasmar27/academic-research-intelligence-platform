import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SimilarityEvaluation {

  case class LshRun(lsh_source: String, hash_tables: Int, path: String, lsh_runtime_ms: Long)

  case class StageTiming(stage: String, covers: String, runtime_ms: Long)

  private val MaxQueries = 1000

  private def timed[T](action: => T): (T, Long) = {
    val start = System.nanoTime()
    val result = action
    (result, (System.nanoTime() - start) / 1000000)
  }

  private def timedWrite(frame: DataFrame, path: String): Long =
    timed(frame.write.mode("overwrite").parquet(path))._2

  def exactPairs(queryPapers: DataFrame, corpus: DataFrame): DataFrame = {
    val queries    = queryPapers.select(col("paper_id"), col("archive"), col("shingles").alias("query_shingles"))
    val candidates = corpus.select(col("paper_id").alias("neighbor_id"), col("archive"), col("shingles").alias("neighbor_shingles"))

    candidates
      .join(broadcast(queries), "archive")
      .filter(col("paper_id") =!= col("neighbor_id"))
      .select(
        col("paper_id"),
        col("neighbor_id"),
        SimilarPapers.jaccardSimilarity(col("query_shingles"), col("neighbor_shingles")).alias("similarity")
      )
      .filter(col("similarity") > 0)
  }

  def lshPairs(corpus: DataFrame, queryIds: DataFrame, hashTables: Int): DataFrame = {
    val bucketEntries = SimilarPapers.lshBucketEntries(corpus, hashTables)
    val queryEntries  = bucketEntries
      .join(broadcast(queryIds.select("paper_id")), Seq("paper_id"), "left_semi")
      .withColumnRenamed("paper_id", "paper_a")
    val corpusEntries = bucketEntries.withColumnRenamed("paper_id", "paper_b")

    val candidatePairs = queryEntries
      .join(corpusEntries, Seq("archive", "hash_table", "bucket"))
      .filter(col("paper_a") =!= col("paper_b"))
      .select("paper_a", "paper_b")
      .distinct()

    SimilarPapers.scoreCandidatePairs(candidatePairs, corpus)
      .select(col("paper_a").alias("paper_id"), col("paper_b").alias("neighbor_id"), col("similarity"))
  }

  def paperRecall(queryIds: DataFrame, exactTopMatches: DataFrame, lshTopMatches: DataFrame): DataFrame = {
    val noNeighbors    = array().cast("array<string>")
    val exactNeighbors = exactTopMatches.groupBy("paper_id").agg(collect_set("neighbor_id").alias("exact_ids"))
    val lshNeighbors   = lshTopMatches.groupBy("paper_id").agg(collect_set("neighbor_id").alias("lsh_ids"))

    val neighborLists = queryIds
      .join(exactNeighbors, Seq("paper_id"), "left")
      .join(lshNeighbors, Seq("paper_id"), "left")
      .select(
        col("paper_id"),
        col("archive"),
        coalesce(col("exact_ids"), noNeighbors).alias("exact_ids"),
        coalesce(col("lsh_ids"), noNeighbors).alias("lsh_ids")
      )

    val exactCount  = size(col("exact_ids"))
    val sharedCount = size(array_intersect(col("exact_ids"), col("lsh_ids")))

    neighborLists.select(
      col("paper_id"),
      col("archive"),
      exactCount.alias("exact_neighbors"),
      size(col("lsh_ids")).alias("lsh_neighbors"),
      sharedCount.alias("shared_neighbors"),
      when(exactCount > 0, sharedCount.cast("double") / exactCount).alias("recall_at_5")
    )
  }

  def summarizeRecall(recallByPaper: DataFrame): DataFrame =
    recallByPaper
      .groupBy("lsh_source", "hash_tables")
      .agg(
        count(lit(1)).alias("queries"),
        count(col("recall_at_5")).alias("evaluated_queries"),
        sum(when(col("recall_at_5").isNull, 1).otherwise(0)).alias("excluded_no_exact_neighbors"),
        avg("recall_at_5").alias("mean_recall_at_5"),
        sum(when(col("recall_at_5").isNotNull && col("lsh_neighbors") === 0, 1).otherwise(0))
          .alias("evaluated_without_lsh_neighbors"),
        sum("shared_neighbors").alias("shared_neighbors"),
        sum("exact_neighbors").alias("exact_neighbors")
      )

  def writeLshRuns(
      corpus: DataFrame,
      queryIds: DataFrame,
      lshOutputPath: String,
      evaluationPath: String,
      comparedTables: Seq[Int]
  ): Seq[LshRun] = {
    val existingPath    = s"$evaluationPath/lsh_top_matches/existing_tables_${SimilarPapers.HashTables}"
    val existingMatches = corpus.sparkSession.read
      .parquet(lshOutputPath)
      .join(broadcast(queryIds.select("paper_id")), Seq("paper_id"), "left_semi")
    val existingRun     = LshRun("existing_output", SimilarPapers.HashTables, existingPath, timedWrite(existingMatches, existingPath))

    val generatedRuns = comparedTables.map { hashTables =>
      val generatedPath = s"$evaluationPath/lsh_top_matches/generated_tables_$hashTables"
      val lshTopMatches = SimilarPapers.rankNeighbors(lshPairs(corpus, queryIds, hashTables), SimilarPapers.MaxNeighbors)

      println(s"\n===== PLAN: LSH top matches ($hashTables hash tables) =====")
      lshTopMatches.explain()

      LshRun("generated", hashTables, generatedPath, timedWrite(lshTopMatches, generatedPath))
    }

    existingRun +: generatedRuns
  }

  def evaluateCorpus(
      papers: DataFrame,
      lshOutputPath: String,
      evaluationPath: String,
      querySize: Int,
      comparedTables: Seq[Int]
  ): Seq[StageTiming] = {
    val spark = papers.sparkSession
    import spark.implicits._

    val corpus = SimilarPapers.buildShingleSets(papers).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val (eligibleCount, corpusMs) = timed(corpus.count())
      println(s"Papers with usable shingles: $eligibleCount")

      val ((queryPapers, queryCount), queryMs) = timed(SimilarPapers.samplePapers(corpus, querySize))
      println(s"Query papers: $queryCount")
      val queryIds = queryPapers.select("paper_id", "archive")

      val exactPath       = s"$evaluationPath/exact_top_matches"
      val exactTopMatches = SimilarPapers.rankNeighbors(exactPairs(queryPapers, corpus), SimilarPapers.MaxNeighbors)
      println("\n===== PLAN: exact top matches =====")
      exactTopMatches.explain()
      val exactMs = timedWrite(exactTopMatches, exactPath)

      val lshRuns = writeLshRuns(corpus, queryIds, lshOutputPath, evaluationPath, comparedTables)

      val recallPath   = s"$evaluationPath/recall_by_paper"
      val exactResults = spark.read.parquet(exactPath)
      val recallByPaper = lshRuns
        .map { run =>
          paperRecall(queryIds, exactResults, spark.read.parquet(run.path))
            .withColumn("lsh_source", lit(run.lsh_source))
            .withColumn("hash_tables", lit(run.hash_tables))
        }
        .reduce(_ unionByName _)
      val recallMs = timedWrite(recallByPaper.coalesce(1), recallPath)

      val summary = summarizeRecall(spark.read.parquet(recallPath))
        .join(lshRuns.toDF().drop("path"), Seq("lsh_source", "hash_tables"))
        .withColumn("exact_runtime_ms", lit(exactMs))
      summary.coalesce(1).write.mode("overwrite").parquet(s"$evaluationPath/summary")

      val lshTimings = lshRuns.map { run =>
        val covers =
          if (run.lsh_source == "existing_output") "read existing LSH Parquet, keep query rows, write"
          else "HashingTF + MinHash signatures for the corpus, query bucket join, exact scoring of candidates, top 5, write"
        StageTiming(s"lsh_${run.lsh_source}_tables_${run.hash_tables}", covers, run.lsh_runtime_ms)
      }

      Seq(
        StageTiming("corpus_shingles_cache", "read sampled papers, tokenize, shingle, fill cache", corpusMs),
        StageTiming("query_sampling", "hash cutoff over the cached corpus", queryMs),
        StageTiming("exact_baseline", "query x same-archive corpus join, exact Jaccard, top 5, write", exactMs)
      ) ++ lshTimings :+ StageTiming("recall", "per-query Recall@5 for every LSH run, write", recallMs)
    } finally {
      corpus.unpersist()
    }
  }

  def printResults(summary: Array[Row], stageTimings: Seq[StageTiming]): Unit = {
    val summaryLines = summary.map { r =>
      f"${r.getAs[String]("lsh_source")}%-16s ${r.getAs[Int]("hash_tables")}%6d ${r.getAs[Long]("queries")}%8d " +
        f"${r.getAs[Long]("evaluated_queries")}%10d ${r.getAs[Long]("excluded_no_exact_neighbors")}%9d " +
        f"${r.getAs[Double]("mean_recall_at_5")}%10.4f ${r.getAs[Long]("lsh_runtime_ms")}%10d ${r.getAs[Long]("exact_runtime_ms")}%10d"
    }
    val timingLines = stageTimings.map(t => f"${t.stage}%-34s ${t.runtime_ms}%10d  ${t.covers}")

    println("\n===== RECALL@5: LSH VS EXACT JACCARD =====")
    println(f"${"lsh_source"}%-16s ${"tables"}%6s ${"queries"}%8s ${"evaluated"}%10s ${"excluded"}%9s ${"recall@5"}%10s ${"lsh_ms"}%10s ${"exact_ms"}%10s")
    summaryLines.foreach(println)

    println("\n===== STAGE TIMINGS (ms) =====")
    timingLines.foreach(println)
  }

  def main(args: Array[String]): Unit = {
    val inputPath      = if (args.length > 0) args(0) else "data/clean_data"
    val lshOutputPath  = if (args.length > 1) args(1) else "data/results/similar_papers"
    val evaluationPath = if (args.length > 2) args(2) else "data/results/similarity_evaluation"
    val corpusSize     = if (args.length > 3) args(3).toInt else 50000
    val querySize      = if (args.length > 4) args(4).toInt else 500
    val comparedTables = if (args.length > 5) args(5).split(",").map(_.trim.toInt).toSeq else Seq(5, 10)
    require(querySize > 0 && querySize <= MaxQueries, s"Query sample size must be between 1 and $MaxQueries")

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("Similar papers evaluation: LSH vs exact Jaccard")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._

    try {
      val ((papers, sampledCount), samplingMs) =
        timed(SimilarPapers.samplePapers(SimilarPapers.paperTexts(spark.read.parquet(inputPath)), corpusSize))
      println(s"Corpus papers sampled: $sampledCount")

      val stageTimings =
        StageTiming("corpus_sampling", "hash cutoff over all paper ids", samplingMs) +:
          evaluateCorpus(papers, lshOutputPath, evaluationPath, querySize, comparedTables)
      stageTimings.toDF().coalesce(1).write.mode("overwrite").parquet(s"$evaluationPath/stage_timings")

      val summary = spark.read.parquet(s"$evaluationPath/summary").orderBy(asc("lsh_source"), asc("hash_tables")).collect()
      printResults(summary, stageTimings)
      println(s"\nSaved evaluation to $evaluationPath")
    } finally {
      spark.stop()
    }
  }
}
