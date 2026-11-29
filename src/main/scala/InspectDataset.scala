import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._  // Col(),max()...

object InspectDataset {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Inspect ArXiv Dataset")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // Read all Parquet files
    val df = spark.read.parquet("data/*.parquet")

    println("\n===== 1. DATASET SIZE =========================")
    println("Total records: " + df.count())
    println("Total columns: " + df.columns.length)

    println("\n===== 2. DATASET SCHEMA =========================")
    df.printSchema()

    // Sample records
    println("\n===== 3. SAMPLE PAPERS =========================")
    df.select(
      "id", "title", "authors",
      "categories", "abstract",
      "versions", "update_date"
    ).show(5, truncate = false)

    // Missing values in important text columns
    println("\n===== 4. MISSING VALUES =========================")

    val textColumns = Seq(
      "id", "submitter", "authors", "title",
      "comments", "journal-ref", "doi",
      "report-no", "categories", "license", "abstract"
    )

    val missingValues = textColumns.map { c => sum(
        when(col(c).isNull || trim(col(c)) === "", 1)
          .otherwise(0)).alias(c)
    }

    df.select(missingValues: _*).show(false)

    // Text quality
    println("\n===== 5. TEXT QUALITY =========================")

    df.select(
      sum(when(length(trim(col("title"))) === 0, 1)
        .otherwise(0)).alias("Empty titles"),

      sum(when(length(trim(col("abstract"))) === 0, 1)
        .otherwise(0)).alias("Empty abstracts"),

      countDistinct("title").alias("Distinct titles"),
      countDistinct("abstract").alias("Distinct abstracts")
    ).show(false)

    // Categories
    println("\n===== 6. CATEGORY ANALYSIS =========================")

    val categoriesDF = df
      .select(
        col("id"),
        explode(split(trim(col("categories")), "\\s+"))
          .alias("category")
      )
      .filter(col("category") =!= "")

    println("Distinct categories: " +
      categoriesDF.select("category").distinct().count())

    println("\nTop 30 categories:")
    categoriesDF.groupBy("category")
      .count()
      .orderBy(desc("count"))
      .show(30, false)

    // Authors
    println("\n===== 7. AUTHORS ANALYSIS =========================")

    df.select(
      avg(size(col("authors_parsed"))).alias("Average authors per paper"),
      min(size(col("authors_parsed"))).alias("Minimum authors"),
      max(size(col("authors_parsed"))).alias("Maximum authors"),

      sum(when(size(col("authors_parsed")) === 0, 1)
        .otherwise(0)).alias("Papers without authors")
    ).show(false)

    println("Distinct authors: " +
      df.select(
          explode(col("authors_parsed")).alias("author_parts")
        )
        .select(concat_ws(" ", col("author_parts")).alias("author"))
        .filter(trim(col("author")) =!= "")
        .distinct()
        .count())

    println("\nAuthors per paper distribution:")
    df.groupBy(size(col("authors_parsed")).alias("authors_count"))
      .count()
      .orderBy("authors_count")
      .show(20, false)

    // Versions
    println("\n===== 8. VERSIONS ANALYSIS =========================")

    df.groupBy(size(col("versions")).alias("versions_count"))
      .count()
      .orderBy("versions_count")
      .show(30, false)

    // Submission date

    println("\n===== 9. SUBMISSION DATE ANALYSIS =========================")

    val dateDF = df.withColumn(
      "submitted_at",
      try_to_timestamp(
        regexp_replace(
          element_at(col("versions"), 1).getField("created"),
          "^[A-Za-z]{3},\\s*",
          ""
        ),
        lit("d MMM yyyy HH:mm:ss z")
      )
    )

    dateDF.select(
      min("submitted_at").alias("Oldest submission"),
      max("submitted_at").alias("Latest submission"),
      sum(when(col("submitted_at").isNull, 1)
        .otherwise(0)).alias("Invalid submission dates")
    ).show(false)

    println("\n===== INVALID DATE SAMPLES =====")
    dateDF
      .filter(col("submitted_at").isNull)
      .select(
        col("id"),
        element_at(col("versions"), 1).getField("created").alias("raw_created")
      )
      .show(20, truncate = false)

    // Duplicate IDs
    println("\n===== 10. DUPLICATE IDS =========================")

    val duplicates = df.groupBy("id")
      .count()
      .filter(col("count") > 1)

    println("Number of duplicated IDs: " + duplicates.count())

    println("\nDuplicate samples:")
    duplicates.orderBy(desc("count")).show(10, false)

    // Licenses
    println("\n===== 11. TOP LICENSES =========================")

    df.groupBy("license")
      .count()
      .orderBy(desc("count"))
      .show(15, false)

    // Update date
    println("\n===== 12. UPDATE DATE RANGE =========================")

    df.select(
      min("update_date").alias("Oldest update"),
      max("update_date").alias("Latest update")
    ).show(false)

    spark.stop()
  }
}
