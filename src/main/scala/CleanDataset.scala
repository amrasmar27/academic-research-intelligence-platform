import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object CleanDataset {

  def main(args: Array[String]): Unit = {

    // 1. Initialize Spark Session
    val spark = SparkSession.builder()
      .appName("Clean ArXiv Dataset")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // 2. Read Raw Dataset
    val rawDF = spark.read.parquet("data/*.parquet")

    // 3. Remove records with missing essential fields
    val validDF = rawDF.filter(
      col("id").isNotNull &&
        trim(col("id")) =!= "" &&
        col("title").isNotNull &&
        trim(col("title")) =!= "" &&
        col("abstract").isNotNull &&
        trim(col("abstract")) =!= "" &&
        col("categories").isNotNull &&
        trim(col("categories")) =!= ""
    )
    // println("After remove records with missing essential fields : " + validDF.count())

    // 4. Clean whitespace in all text columns
    val textColumns = Seq(
      "id", "submitter", "authors", "title",
      "comments", "journal-ref", "doi", "report-no",
      "categories", "license", "abstract"
    )

    val cleanedDF = textColumns.foldLeft(validDF) { (df, columnName) =>
      df.withColumn(columnName, trim(col(columnName)))
    }

    // 5. Find duplicate paper IDs
    // val duplicateIDs = cleanedDF
    //  .groupBy("id")
    //  .count()
    //  .filter(col("count") > 1)

    // println("\n========== DUPLICATE ANALYSIS ==========")
    // println("Duplicate ID groups: " + duplicateIDs.count())
    // duplicateIDs.show(10, truncate = false)

    // 6. Remove duplicate papers, keeping the latest record
    val windowSpec = Window
      .partitionBy("id")
      .orderBy(col("update_date").desc_nulls_last)

    val deduplicatedDF = cleanedDF
      .withColumn("row_number", row_number().over(windowSpec))
      .filter(col("row_number") === 1)
      .drop("row_number")

   // println("\n========== DUPLICATE REMOVAL SUMMARY ==========")
   // println("After deduplication  : " + deduplicatedDF.count())
   // println("Removed records      : " +
   //   (cleanedDF.count() - deduplicatedDF.count()))

    // 7. Prepare authors list
    // authors : J. Bauer and A.C. Hewson | authors_parsed: [[Bauer, J., ], [Hewson, A. C., ]] | authors_list:  [J. Bauer, A. C. Hewson]
    val authorsDF = deduplicatedDF.withColumn(
      "authors_list",
      transform(
        col("authors_parsed"),
        author => trim(
          concat_ws(" ", author(1), author(0))
        )
      )
    )

    // 8. Prepare categories
    val categoriesDF = authorsDF
      .withColumn("categories", split(col("categories"), "\\s+"))
      .withColumn("primary_category", element_at(col("categories"), 1))
    // EX: categories: [quant-ph, math-ph, math.MP]   primary_category: quant-ph

    // 9. Extract year
    // update_date -> Ex: |2015-05-13 00:00:00|
    val yearDF = categoriesDF.withColumn("last_updated_year", year(col("update_date")))
    // yearDF.select("update_date", "last_updated_year").show(5, truncate = false)

    // 10. Extract first submission date
    //EX:
    // versions: [{v1, Sat, 31 Mar 2007 04:24:59 GMT}]
    // submitted_at: 2007-03-31 04:24:59
    // first_submission_year: 2007
    val submittedDF = yearDF.withColumn(
      "submitted_at",
      to_timestamp(
        regexp_replace(
          element_at(col("versions"), 1).getField("created"), "^[A-Za-z]{3}, ", "")
        , "d MMM yyyy HH:mm:ss 'GMT'"
      )
    )
    //submittedDF.select("id", "versions", "submitted_at").show(5, truncate = false)

    val finalDF = submittedDF.withColumn("first_submission_year", year(col("submitted_at")))
    //finalDF.select("id", "submitted_at", "first_submission_year", "update_date", "last_updated_year").show(10, truncate = false)

    finalDF.printSchema()

    // 11. Save clean data into "data/clean_data"
    finalDF.write.mode("overwrite").parquet("data/clean_data")

  }

}
