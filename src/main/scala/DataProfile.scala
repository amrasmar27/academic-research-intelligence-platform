import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import java.nio.file.{Files, Paths}
import java.nio.charset.StandardCharsets

object DataProfile {
  def main(args: Array[String]): Unit = {
    // 1. Initialize Spark Session
    val spark = SparkSession.builder()
      .appName("ArXivPulse Data Profile")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // 2. Read Clean Dataset
    val df = spark.read.parquet("data/clean_data")

    // 3. Dataset Overview
    val totalPapers = df.count()
    val totalColumns = df.columns.length

    // 4. Submission Date Analysis
    val dateStats = df.agg(
      min("submitted_at").alias("oldest"),
      max("submitted_at").alias("latest"),
      count(when(col("submitted_at").isNull, 1)).alias("missing")
    ).first()

    val oldestDate = dateStats.getAs[java.sql.Timestamp]("oldest").toString
    val latestDate = dateStats.getAs[java.sql.Timestamp]("latest").toString
    val missingDates = dateStats.getAs[Long]("missing")

    // 5. Category Analysis
    val categoriesDF = df
      .select(explode(col("categories")).alias("category"))
      .filter(col("category").isNotNull && trim(col("category")) =!= "")

    val distinctCategories =
      categoriesDF.select("category").distinct().count()

    val topCategories = categoriesDF
      .groupBy("category")
      .count()
      .orderBy(desc("count"))
      .limit(10)
      .collect()
      .map { row =>
        s"""{"category":"${row.getAs[String]("category")}","count":${row.getAs[Long]("count")}}"""
      }
      .mkString("[", ",", "]")

    // 6. Authors Analysis
    val authorsDF = df.withColumn(
      "authors_count",
      size(col("authors_list"))
    )

    val authorStats = authorsDF.agg(
      avg("authors_count").alias("average"),
      min("authors_count").alias("minimum"),
      max("authors_count").alias("maximum")
    ).first()

    val averageAuthors = authorStats.getAs[Double]("average")
    val minimumAuthors = authorStats.getAs[Int]("minimum")
    val maximumAuthors = authorStats.getAs[Int]("maximum")

    // 7. Data Quality
    val importantColumns = Seq(
      "id", "title", "abstract", "categories",
      "authors_list", "submitted_at"
    )

    val missingValues = importantColumns.map { columnName =>
      sum(
        when(
          col(columnName).isNull || col(columnName).cast("string") === "", 1
        ).otherwise(0)
      ).alias(columnName)
    }

    val qualityRow = df.select(missingValues: _*).first()

    val qualityJson = importantColumns.map { columnName =>
      val missing = qualityRow.getAs[Long](columnName)
      s""""$columnName":$missing"""
    }.mkString("{", ",", "}")

    // 8. Papers Per Year
    val papersPerYear = df
      .groupBy("first_submission_year")
      .count()
      .orderBy("first_submission_year")
      .collect()
      .map { row =>
        s"""{"year":${row.getAs[Int]("first_submission_year")},"count":${row.getAs[Long]("count")}}"""
      }
      .mkString("[", ",", "]")

    // 9. Batch / Streaming Split
    val cutoff = "2025-10-22 17:59:58"

    val splitDF = df.withColumn(
      "data_type",
      when(
        col("submitted_at") >= to_timestamp(lit(cutoff)),
        "Streaming"
      ).otherwise("Batch")
    )

    val splitRows = splitDF.groupBy("data_type").count().collect()

    val splitJson = splitRows.map { row =>
      s""""${row.getAs[String]("data_type")}":${row.getAs[Long]("count")}"""
    }.mkString("{", ",", "}")

    // 10. Create JSON
    val json =
      s"""{
         |  "total_papers": $totalPapers,
         |  "total_columns": $totalColumns,
         |  "dates": {
         |    "oldest": "$oldestDate",
         |    "latest": "$latestDate",
         |    "missing": $missingDates
         |  },
         |  "categories": {
         |    "distinct": $distinctCategories,
         |    "top_10": $topCategories
         |  },
         |  "authors": {
         |    "average": $averageAuthors,
         |    "minimum": $minimumAuthors,
         |    "maximum": $maximumAuthors
         |  },
         |  "data_quality": $qualityJson,
         |  "papers_per_year": $papersPerYear,
         |  "batch_streaming": $splitJson
         |}""".stripMargin

    // 11. Save JSON File
    val outputPath = Paths.get("data/output/data_profile.json")

    Files.createDirectories(outputPath.getParent)

    Files.write(outputPath, json.getBytes(StandardCharsets.UTF_8))

    println("Data Profile JSON saved successfully!")
    println(s"File: ${outputPath.toAbsolutePath}")

    // 12. Finish
    spark.stop()
  }
}
