package streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, from_json}
import org.apache.spark.sql.types._

object Day1StreamTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Day1StreamTest")
      .master("local[*]")
      .getOrCreate()

    // 1) Read from Kafka
    val raw = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "test.papers")
      .option("startingOffsets", "earliest")
      .load()

    // 2) Bytes to JSON text
    val text = raw.selectExpr("CAST(value AS STRING) AS json")

    // 3) Expected shape
    val schema = new StructType()
      .add("id", StringType)
      .add("title", StringType)
      .add("primary_category", StringType)
      .add("submitted_at", StringType)

    // 4) Parse into columns
    val parsed = text.select(from_json(col("json"), schema).as("data")).select("data.*")

    // 5) Print to console (this is what starts everything)
    val query = parsed.writeStream
      .format("console")
      .option("checkpointLocation", "checkpoints/day1-stream-test")
      .start()

    query.awaitTermination()
  }
}