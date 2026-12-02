import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.storage.StorageLevel

object HyperLogLogAuthors {

  case class MethodResult(
    method: String,
    rsd: Option[Double],
    distinct_authors: Long,
    abs_error_pct: Option[Double],
    runtime_ms: Long
  )

  private val EstimateRsds = Seq(0.05, 0.02)

  def normalizedAuthorNames(papers: DataFrame): DataFrame = {
    val rawNames = papers.select(explode(col("authors_list")).alias("raw_name"))

    val singleSpaced = regexp_replace(col("raw_name"), "(?U)\\s+", " ")

    val authorNames = rawNames
      .select(lower(trim(singleSpaced)).alias("author_name"))
      .filter(col("author_name").isNotNull && col("author_name") =!= "")

    authorNames
  }

  def absErrorPct(estimate: Long, exact: Long): Option[Double] =
    if (exact == 0) {
      if (estimate == 0) Some(0.0) else None
    } else {
      Some(math.abs(estimate - exact).toDouble / exact * 100)
    }

  private def timed[T](action: => T): (T, Long) = {
    val start = System.nanoTime()
    val result = action
    (result, (System.nanoTime() - start) / 1000000)
  }

  
  def compareAuthorCounts(authorNames: DataFrame): Seq[MethodResult] = {
    val cachedNames = authorNames.persist(StorageLevel.MEMORY_AND_DISK)
    try {
      val nameRows = cachedNames.count()
      println(s"\nAuthor name rows (duplicates included): $nameRows")

      val exactQuery = cachedNames.agg(countDistinct("author_name"))
      println("\n===== PLAN: exact countDistinct =====")
      exactQuery.explain()
      val (exact, exactMs) = timed(exactQuery.first().getLong(0))
      val exactResult =
        MethodResult("exact_countDistinct", None, exact, absErrorPct(exact, exact), exactMs)

      val estimateResults = EstimateRsds.map { rsd =>
        val estimateQuery = cachedNames.agg(approx_count_distinct("author_name", rsd))
        println(s"===== PLAN: approx_count_distinct (rsd = $rsd) =====")
        estimateQuery.explain()
        val (estimate, estimateMs) = timed(estimateQuery.first().getLong(0))
        MethodResult("approx_count_distinct", Some(rsd), estimate, absErrorPct(estimate, exact), estimateMs)
      }

      exactResult +: estimateResults
    } finally {
      cachedNames.unpersist()
    }
  }

  def printResults(results: Seq[MethodResult]): Unit = {
    val header =
      f"${"method"}%-22s ${"rsd"}%6s ${"distinct_authors"}%17s ${"abs_error_pct"}%14s ${"runtime_ms"}%11s"
    val formatted = results.map { r =>
      val rsd   = r.rsd.map(v => f"$v%.2f").getOrElse("-")
      val error = r.abs_error_pct.map(v => f"$v%.4f").getOrElse("n/a")
      f"${r.method}%-22s $rsd%6s ${r.distinct_authors}%17d $error%14s ${r.runtime_ms}%11d"
    }

    println("\n===== HYPERLOGLOG VS EXACT =====")
    println(header)
    formatted.foreach(println)

    if (results.exists(r => r.rsd.isEmpty && r.distinct_authors == 0)) {
      println("Exact count is 0: the error is undefined for a non-zero estimate and is left empty.")
    }
  }

  def main(args: Array[String]): Unit = {
    val inputPath  = if (args.length > 0) args(0) else "data/clean_data"
    val outputPath = if (args.length > 1) args(1) else "data/results/hll_vs_exact"

    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("HyperLogLog vs exact author count")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    import spark.implicits._

    try {
      val papers = spark.read.parquet(inputPath).select("authors_list")
      val authorNames = normalizedAuthorNames(papers)
      val results = compareAuthorCounts(authorNames)

      printResults(results)
      results.toDF()
        .coalesce(1)
        .write
        .mode("overwrite")
        .parquet(outputPath)
      println(s"\nSaved results to $outputPath")
    } finally {
      spark.stop()
    }
  }
}
