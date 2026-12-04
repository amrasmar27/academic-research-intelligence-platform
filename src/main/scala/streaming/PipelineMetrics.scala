package streaming

import org.apache.spark.sql.streaming.StreamingQueryListener
import org.apache.spark.sql.streaming.StreamingQueryListener._
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}

class PipelineMetrics(queryName: String) extends StreamingQueryListener {

  private val http = HttpClient.newHttpClient()

  private def call(method: String, path: String, body: String): Int = {
    val request = HttpRequest.newBuilder(URI.create("http://localhost:9200" + path))
      .header("Content-Type", "application/json")
      .method(method, HttpRequest.BodyPublishers.ofString(body))
      .build()
    http.send(request, HttpResponse.BodyHandlers.ofString()).statusCode()
  }

  // Spark can report NaN or Infinity when there is nothing to measure; JSON does not allow that
  private def safe(x: Double): Double =
    if (x.isNaN || x.isInfinite) 0.0 else x

  override def onQueryStarted(event: QueryStartedEvent): Unit = {}

  override def onQueryTerminated(event: QueryTerminatedEvent): Unit = {}

  override def onQueryProgress(event: QueryProgressEvent): Unit = {
    val p = event.progress

    val json =
      s"""{"query":"$queryName","batch_id":${p.batchId},"timestamp":"${p.timestamp}",""" +
        s""" "num_input_rows":${p.numInputRows},"input_rows_per_sec":${safe(p.inputRowsPerSecond)},""" +
        s""" "processed_rows_per_sec":${safe(p.processedRowsPerSecond)},"batch_duration_ms":${p.batchDuration}}"""

    val status = call("POST", "/pipeline_metrics/_doc", json)
    println(s"[$queryName] batch=${p.batchId} rows=${p.numInputRows} -> saved (status $status)")
  }
}