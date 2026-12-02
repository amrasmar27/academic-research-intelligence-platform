package streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, from_json, to_timestamp, window}
import org.apache.spark.sql.types._

object StreamWindows {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("StreamWindows")
      .master("local[*]")
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "test.papers")
      .option("startingOffsets", "earliest")
      .load()

    val text = raw.selectExpr("CAST(value AS STRING) AS json")

    val schema = new StructType()
      .add("id", StringType)
      .add("title", StringType)
      .add("primary_category", StringType)
      .add("submitted_at", StringType)

    val parsed = text.select(from_json(col("json"), schema).as("data")).select("data.*")

    val withTime = parsed.withColumn("submitted", to_timestamp(col("submitted_at")))

    val weekly = withTime
      .withWatermark("submitted", "2 days")
      .groupBy(window(col("submitted"), "7 days", "7 days", "4 days"), col("primary_category"))
      .count()

    val query = weekly.writeStream
      .outputMode("update")
      .format("console")
      .option("truncate", "false")
      .option("checkpointLocation", "checkpoints/stream-windows")
      .start()

    query.awaitTermination()
  }
}