import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object CheckDataSplit {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("CheckDataSplit")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val df = spark.read.parquet("data/clean_data")

    df.agg(
      min("submitted_at").as("OldestSubmission"),
      max("submitted_at").as("NewestSubmission")
    ).show(false)

    val newestDate = df.select(max("submitted_at")).first().getTimestamp(0)
    val cutoff = lit(java.sql.Timestamp.valueOf(
      newestDate.toLocalDateTime.minusMonths(12)
    ))

    val result = df.agg(
      count("*").as("Total"),
      sum(when(col("submitted_at") < cutoff, 1).otherwise(0)).as("Batch"),
      sum(when(col("submitted_at") >= cutoff, 1).otherwise(0)).as("Streaming"),
      sum(when(col("submitted_at").isNull, 1).otherwise(0)).as("MissingDate")
    )

    result.show(false)

    spark.stop()
  }
}
