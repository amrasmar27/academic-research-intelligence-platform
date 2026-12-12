import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import java.io.IOException
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.net.{InetAddress, InetSocketAddress, URI, URLDecoder}
import java.nio.charset.StandardCharsets
import java.time.Duration
import java.util.concurrent.Executors

// The web service that the Streamlit pages call (the "bridge").
// It answers with JSON on localhost. Each endpoint is one line in route() below.
// Usage: SearchServer [port] [esUrl] [index]      (defaults: 8080 http://localhost:9200 papers)
// The search logic itself is in PaperSearch.scala. Endpoints: see docs/search-api.md

// Errors with a matching HTTP status
class BadRequest(message: String) extends Exception(message)
class NotFound(message: String) extends Exception(message)
class EsError(message: String) extends Exception(message)
class Unavailable(message: String) extends Exception(message)

object Json {
  val mapper = new ObjectMapper()

  // Small helpers to build JSON objects and arrays
  def obj(entries: (String, JsonNode)*): ObjectNode = {
    val node = mapper.createObjectNode()
    entries.foreach { case (key, value) => node.set[JsonNode](key, value) }
    node
  }

  def arr(values: JsonNode*): ArrayNode = {
    val node = mapper.createArrayNode()
    values.foreach(value => node.add(value))
    node
  }

  def txt(s: String): JsonNode = mapper.getNodeFactory.textNode(s)

  def num(n: Long): JsonNode = mapper.getNodeFactory.numberNode(n)

  def dbl(d: Double): JsonNode = mapper.getNodeFactory.numberNode(d)

  def bool(b: Boolean): JsonNode = mapper.getNodeFactory.booleanNode(b)
}

// Sends requests to Elasticsearch (shared by every part that needs it)
class EsClient(val url: String) {
  import Json._

  private val client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  // Sends one request and returns the reply as JSON
  def request(method: String, path: String, body: Option[JsonNode] = None): JsonNode = {
    val publisher = body match {
      case Some(json) => HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(json))
      case None       => HttpRequest.BodyPublishers.noBody()
    }
    val httpRequest = HttpRequest.newBuilder()
      .uri(URI.create(url + path))
      .timeout(Duration.ofSeconds(30))
      .header("Content-Type", "application/json")
      .method(method, publisher)
      .build()
    val response =
      try client.send(httpRequest, HttpResponse.BodyHandlers.ofString())
      catch { case _: IOException => throw new EsError(s"Cannot reach Elasticsearch at $url") }
    if (response.statusCode() >= 400)
      throw new EsError(s"Elasticsearch error ${response.statusCode()}: ${response.body().take(300)}")
    mapper.readTree(response.body())
  }
}

object SearchServer {
  import Json._

  private def parseQuery(raw: String): Map[String, String] =
    if (raw == null || raw.isEmpty) Map.empty
    else raw.split("&").filter(_.nonEmpty).map { pair =>
      val i = pair.indexOf('=')
      val (key, value) = if (i < 0) (pair, "") else (pair.substring(0, i), pair.substring(i + 1))
      URLDecoder.decode(key, StandardCharsets.UTF_8) -> URLDecoder.decode(value, StandardCharsets.UTF_8)
    }.toMap

  private def optInt(params: Map[String, String], name: String): Option[Int] =
    params.get(name).filter(_.nonEmpty).map { value =>
      try value.toInt
      catch { case _: NumberFormatException => throw new BadRequest(s"'$name' must be a number") }
    }

  // Tells if Elasticsearch is reachable and how many papers it has
  private def health(es: EsClient, index: String, similar: SimilarPapersSource): JsonNode =
    try {
      val count = es.request("GET", s"/$index/_count").path("count").asLong()
      obj("status" -> txt("ok"), "elasticsearch" -> txt("up"), "papers" -> num(count), "similar_papers" -> similar.status)
    } catch {
      case _: EsError => obj("status" -> txt("ok"), "elasticsearch" -> txt("down"), "similar_papers" -> similar.status)
    }

  // One line per endpoint. Other parts of the project add their own routes here.
  private def route(path: String, params: Map[String, String], es: EsClient, index: String,
                    api: PaperSearch, similar: SimilarPapersSource): JsonNode = path match {
    case "/health" => health(es, index, similar)
    case "/search" =>
      val sort = params.getOrElse("sort", "relevance")
      if (!Set("relevance", "newest", "oldest").contains(sort))
        throw new BadRequest("'sort' must be relevance, newest or oldest")
      val field = params.getOrElse("field", "all")
      if (!Set("all", "title", "abstract", "author", "id").contains(field))
        throw new BadRequest("'field' must be all, title, abstract, author or id")
      val categories = params.get("categories").toSeq.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
      api.search(params.getOrElse("q", ""), categories, optInt(params, "year_from"), optInt(params, "year_to"),
        sort, optInt(params, "page").getOrElse(1), optInt(params, "size").getOrElse(10), field)
    case "/paper" =>
      val id = params.getOrElse("id", "")
      if (id.trim.isEmpty) throw new BadRequest("'id' is required")
      api.getPaper(id)
    case "/recent" =>
      api.recent(optInt(params, "limit").getOrElse(10), params.get("category").filter(_.nonEmpty))
    case "/categories" => api.categoryCounts(optInt(params, "limit").getOrElse(12))
    case "/years"      => api.years()
    case "/similar" =>
      val id = params.getOrElse("id", "")
      if (id.trim.isEmpty) throw new BadRequest("'id' is required")
      similar.similarTo(id.trim)
    case _             => throw new NotFound(s"Unknown path $path")
  }

  // Runs one request and always answers with JSON
  private def respond(exchange: HttpExchange, es: EsClient, index: String, api: PaperSearch,
                      similar: SimilarPapersSource): Unit = {
    val (status, json) =
      try {
        if (exchange.getRequestMethod != "GET") throw new BadRequest("Only GET is supported")
        val uri = exchange.getRequestURI
        (200, route(uri.getPath, parseQuery(uri.getRawQuery), es, index, api, similar))
      } catch {
        case e: BadRequest  => (400, obj("error" -> txt(e.getMessage)))
        case e: NotFound    => (404, obj("error" -> txt(e.getMessage)))
        case e: EsError     => (503, obj("error" -> txt(e.getMessage)))
        case e: Unavailable => (503, obj("error" -> txt(e.getMessage)))
        case e: Exception   => (500, obj("error" -> txt("Server error: " + e.getMessage)))
      }
    val bytes = mapper.writeValueAsBytes(json)
    exchange.getResponseHeaders.add("Content-Type", "application/json; charset=utf-8")
    exchange.sendResponseHeaders(status, bytes.length.toLong)
    val out = exchange.getResponseBody
    out.write(bytes)
    out.close()
  }

  private def loadSimilarPapers(es: EsClient, similarMode: String, similarPath: String, similarIndex: String,
                                maxBucketSize: Int): SimilarPapersSource = similarMode match {
    case SimilarPapersLookup.Mode =>
      SimilarPapersLookup.load(similarPath)
    case FullCorpusSimilarPapers.Mode =>
      val similar = new FullCorpusSimilarPapers(similarIndex, maxBucketSize, () => EsLshIndex.open(es, similarIndex))
      val status = similar.status
      if (status.path("available").asBoolean())
        println(s"Similar papers: full_corpus mode, index $similarIndex with ${status.path("indexed_papers").asLong()} papers, " +
          s"max bucket size $maxBucketSize")
      else
        println(s"Similar papers: full_corpus mode, index $similarIndex is NOT available: ${status.path("error").asText()}")
      similar
    case other =>
      throw new IllegalArgumentException(
        s"Similar papers mode must be ${SimilarPapersLookup.Mode} or ${FullCorpusSimilarPapers.Mode}, not $other")
  }

  def main(args: Array[String]): Unit = {
    val port  = if (args.length > 0) args(0).toInt else 8080
    val esUrl = if (args.length > 1) args(1) else "http://localhost:9200"
    val index = if (args.length > 2) args(2) else "papers"
    val similarPath = if (args.length > 3) args(3) else "data/results/similar_papers"
    val similarMode = if (args.length > 4) args(4) else SimilarPapersLookup.Mode
    val similarIndex = if (args.length > 5) args(5) else SimilarPapersIndex.DefaultIndexName
    val maxBucketSize = if (args.length > 6) args(6).toInt else FullCorpusSimilarPapers.DefaultMaxBucketSize
    val es = new EsClient(esUrl)
    val api = new PaperSearch(es, index)
    val similar = loadSimilarPapers(es, similarMode, similarPath, similarIndex, maxBucketSize)

    // Only reachable from this computer
    val server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress, port), 0)
    server.createContext("/", new HttpHandler {
      override def handle(exchange: HttpExchange): Unit = respond(exchange, es, index, api, similar)
    })
    server.setExecutor(Executors.newFixedThreadPool(8))
    server.start()
    println(s"Search service running on http://localhost:$port (Elasticsearch: $esUrl, index: $index)")
    println("Press Ctrl+C to stop")

    // Keep the program alive
    Thread.currentThread().join()
  }
}
