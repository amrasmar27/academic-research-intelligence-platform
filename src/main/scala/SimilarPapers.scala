import org.apache.spark.ml.feature.{HashingTF, MinHashLSH, NGram, RegexTokenizer, StopWordsRemover}
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object SimilarPapers {

  val MaxNeighbors = 5
  val HashTables = 5
  val ShingleFeatures = 1 << 20
  val LshSeed = 42L
  val TokenPattern = "[^\\p{L}\\p{N}]+"
  val MinTokenLength = 2
  val ShingleSize = 2

  def paperTexts(rawPapers: DataFrame): DataFrame =
    rawPapers.select(
      col("id").alias("paper_id"),
      substring_index(col("primary_category"), ".", 1).alias("archive"),
      concat_ws(" ", col("title"), col("abstract")).alias("text")
    )

  def samplePapers(papers: DataFrame, sampleSize: Int): (DataFrame, Long) = {
    val hashedPapers = papers.withColumn("sample_hash", xxhash64(col("paper_id")))

    val sampleCutoff = hashedPapers
      .select("sample_hash")
      .orderBy("sample_hash")
      .limit(sampleSize)
      .agg(count(lit(1)), max("sample_hash"))
      .first()

    val sampledPapers = hashedPapers
      .filter(col("sample_hash") <= lit(sampleCutoff.get(1)))
      .drop("sample_hash")

    (sampledPapers, sampleCutoff.getLong(0))
  }

  def buildShingleSets(papers: DataFrame): DataFrame = {
    val tokenizer = new RegexTokenizer()
      .setInputCol("text")
      .setOutputCol("tokens")
      .setPattern(TokenPattern)
      .setMinTokenLength(MinTokenLength)
    val stopWordsRemover = new StopWordsRemover()
      .setInputCol("tokens")
      .setOutputCol("words")
    val twoWordShingles = new NGram()
      .setN(ShingleSize)
      .setInputCol("words")
      .setOutputCol("bigrams")

    val words = stopWordsRemover.transform(tokenizer.transform(papers))

    twoWordShingles.transform(words)
      .select(col("paper_id"), col("archive"), array_distinct(col("bigrams")).alias("shingles"))
      .filter(size(col("shingles")) > 0)
  }

  def minHashSignatures(shingleSets: DataFrame, hashTables: Int = HashTables): DataFrame = {
    val shingleVectors = new HashingTF()
      .setInputCol("shingles")
      .setOutputCol("features")
      .setNumFeatures(ShingleFeatures)
      .setBinary(true)
      .transform(shingleSets)

    val minHash = new MinHashLSH()
      .setInputCol("features")
      .setOutputCol("hashes")
      .setNumHashTables(hashTables)
      .setSeed(LshSeed)

    val tableBuckets = (0 until hashTables).map { hashTable =>
      vector_to_array(col("hashes").getItem(hashTable)).getItem(0).cast("long")
    }

    minHash.fit(shingleVectors)
      .transform(shingleVectors)
      .select(col("paper_id"), col("archive"), col("shingles"), array(tableBuckets: _*).alias("signature"))
  }

  def signatureEntries(signatures: DataFrame): DataFrame =
    signatures.select(col("paper_id"), col("archive"), posexplode(col("signature")).as(Seq("hash_table", "bucket")))

  def lshBucketEntries(shingleSets: DataFrame, hashTables: Int = HashTables): DataFrame =
    signatureEntries(minHashSignatures(shingleSets, hashTables))

  def findCandidatePairs(bucketEntries: DataFrame): DataFrame = {
    val leftEntries  = bucketEntries.withColumnRenamed("paper_id", "paper_a")
    val rightEntries = bucketEntries.withColumnRenamed("paper_id", "paper_b")

    leftEntries
      .join(rightEntries, Seq("archive", "hash_table", "bucket"))
      .filter(col("paper_a") < col("paper_b"))
      .select("paper_a", "paper_b")
      .distinct()
  }

  def jaccardSimilarity(shinglesA: Column, shinglesB: Column): Column = {
    val intersectionSize = size(array_intersect(shinglesA, shinglesB))
    val unionSize        = size(array_union(shinglesA, shinglesB))

    intersectionSize.cast("double") / unionSize
  }

  def scoreCandidatePairs(candidatePairs: DataFrame, shingleSets: DataFrame): DataFrame = {
    val shinglesA = shingleSets.select(col("paper_id").alias("paper_a"), col("shingles").alias("shingles_a"))
    val shinglesB = shingleSets.select(col("paper_id").alias("paper_b"), col("shingles").alias("shingles_b"))

    candidatePairs
      .join(shinglesA, "paper_a")
      .join(shinglesB, "paper_b")
      .select(
        col("paper_a"),
        col("paper_b"),
        jaccardSimilarity(col("shingles_a"), col("shingles_b")).alias("similarity")
      )
      .filter(col("similarity") > 0)
  }

  def rankNeighbors(neighborPairs: DataFrame, maxNeighbors: Int): DataFrame = {
    val byPaper = Window
      .partitionBy("paper_id")
      .orderBy(desc("similarity"), asc("neighbor_id"))

    neighborPairs
      .withColumn("rank", row_number().over(byPaper))
      .filter(col("rank") <= maxNeighbors)
      .select("paper_id", "neighbor_id", "rank", "similarity")
  }

  def rankTopMatches(scoredPairs: DataFrame, maxNeighbors: Int): DataFrame = {
    val bothDirections = array(
      struct(col("paper_a").alias("paper_id"), col("paper_b").alias("neighbor_id")),
      struct(col("paper_b").alias("paper_id"), col("paper_a").alias("neighbor_id"))
    )

    val directedPairs = scoredPairs
      .select(explode(bothDirections).alias("pair"), col("similarity"))
      .select(col("pair.paper_id"), col("pair.neighbor_id"), col("similarity"))

    rankNeighbors(directedPairs, maxNeighbors)
  }

  def writeTopMatches(papers: DataFrame, outputPath: String): Unit = {
    val shingleSets = buildShingleSets(papers).persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val shingledCount = shingleSets.count()
      println(s"Papers with usable shingles: $shingledCount")
      require(shingledCount > 0, "No paper has usable shingles")

      val candidatePairs = findCandidatePairs(lshBucketEntries(shingleSets))
      val scoredPairs    = scoreCandidatePairs(candidatePairs, shingleSets)
      val topMatches     = rankTopMatches(scoredPairs, MaxNeighbors)

      println("\n===== PLAN: top matches =====")
      topMatches.explain()

      topMatches.write
        .mode("overwrite")
        .parquet(outputPath)
    } finally {
      shingleSets.unpersist()
    }
  }

  def main(args: Array[String]): Unit = {
    val inputPath  = if (args.length > 0) args(0) else "data/clean_data"
    val outputPath = if (args.length > 1) args(1) else "data/results/similar_papers"
    val sampleSize = if (args.length > 2) args(2).toInt else 50000

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("Similar papers with MinHash LSH")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    try {
      val startTime = System.nanoTime()

      val (papers, sampledCount) = samplePapers(paperTexts(spark.read.parquet(inputPath)), sampleSize)
      println(s"Sampled papers: $sampledCount")

      writeTopMatches(papers, outputPath)

      val elapsedSeconds = (System.nanoTime() - startTime) / 1e9
      println(f"\nSaved top matches to $outputPath in $elapsedSeconds%.1f s")
    } finally {
      spark.stop()
    }
  }
}
