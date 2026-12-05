import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object BatchAnalytics {
  def main(args: Array[String]): Unit = {

    // 1. Initialize Spark Session
    val spark = SparkSession.builder()
      .appName("ArXivPulse Batch Analytics")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    // 2. Read Clean Dataset
    val cleanDF = spark.read.parquet("data/clean_data")

    // 3. Prepare data for analytics
    val papersDF = cleanDF
      .filter(
        col("submitted_at").isNotNull &&
          col("categories").isNotNull &&
          size(col("categories")) > 0
      )
      .withColumn("category", explode(col("categories")))
      .filter(
        col("category").isNotNull &&
          trim(col("category")) =!= ""
      )
      .withColumn("week_start", to_date(date_trunc("week", col("submitted_at"))))
      .withColumn("month_start", to_date(date_trunc("month", col("submitted_at"))))

    // 4. Category Weekly Analytics
    val categoryWeekly = papersDF
      .groupBy("week_start", "category")
      .agg(count("*").alias("paper_count"))

    // 5. Category Monthly Analytics
    val categoryMonthly = papersDF
      .groupBy("month_start", "category")
      .agg(count("*").alias("paper_count"))

    // 6. Prepare Complete Weekly Calendar
    val minWeek = categoryWeekly
      .agg(min("week_start").cast("string"))
      .first()
      .getString(0)

    val maxWeek = categoryWeekly
      .agg(max("week_start").cast("string"))
      .first()
      .getString(0)

    val weeks = spark.range(1)
      .select(
        explode(
          sequence(
            lit(minWeek.toString).cast("date"),
            lit(maxWeek.toString).cast("date"),
            expr("interval 7 days")
          )
        ).alias("week_start")
      )

    val categories = papersDF.select("category").distinct()

    val completeWeekly = weeks
      .crossJoin(categories)
      .join(
        categoryWeekly,
        Seq("week_start", "category"),
        "left"
      )
      .na.fill(0, Seq("paper_count"))

    // 7. Growth Top 10
    val growthWindow = Window
      .partitionBy("category")
      .orderBy("week_start")

    val growthComparison = completeWeekly
      .withColumn(
        "previous_week_count",
        lag(col("paper_count"), 1).over(growthWindow)
      )

    val growthTop10 = growthComparison
      .filter(
        col("previous_week_count").isNotNull &&
          col("previous_week_count") >= 20
      )
      .withColumn(
        "growth_percentage",
        (
          (col("paper_count") - col("previous_week_count")) /
            col("previous_week_count")
          ) * 100
      )
      .orderBy(col("growth_percentage").desc)
      .limit(10)

    // 8. Weekly Baseline
    val weeklyBaseline = completeWeekly
      .groupBy("category")
      .agg(
        avg(col("paper_count")).alias("average_weekly_papers")
      )

    // 9. Save Results
    categoryWeekly.write
      .mode("overwrite")
      .parquet("data/results/category_weekly")

    categoryMonthly.write
      .mode("overwrite")
      .parquet("data/results/category_monthly")

    growthTop10.write
      .mode("overwrite")
      .parquet("data/results/growth_top10")

    weeklyBaseline.write
      .mode("overwrite")
      .parquet("data/results/weekly_baseline")

    // 10. Show Results
    println("========== CATEGORY WEEKLY ==========")
    categoryWeekly.orderBy("week_start").show(10, truncate = false)

    println("========== CATEGORY MONTHLY ==========")
    categoryMonthly.orderBy("month_start").show(10, truncate = false)

    println("========== GROWTH TOP 10 ==========")
    growthTop10.show(10, truncate = false)

    println("========== WEEKLY BASELINE ==========")
    weeklyBaseline.show(10, truncate = false)

    println("Batch Analytics completed successfully!")

    spark.stop()
  }
}
