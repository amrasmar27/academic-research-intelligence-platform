
ThisBuild / version := "0.1.0"

ThisBuild / scalaVersion := "2.13.16"

lazy val root = (project in file("."))
  .settings(
    name := "academic-research-intelligence-platform",

    libraryDependencies ++= Seq(
      // Apache Spark
      "org.apache.spark" %% "spark-sql" % "4.0.1",
      "org.apache.spark" %% "spark-mllib" % "4.0.1",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "4.0.1",

      // Apache Kafka
      "org.apache.kafka" % "kafka-clients" % "3.9.1",

      // Elasticsearch Java Client
      "co.elastic.clients" % "elasticsearch-java" % "8.15.1",

      "org.scalatest" %% "scalatest" % "3.2.19" % Test
    )
  )
