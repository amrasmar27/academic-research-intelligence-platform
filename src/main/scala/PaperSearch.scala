import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, BooleanNode, ObjectNode}

import scala.jdk.CollectionConverters._

// The search logic: builds the Elasticsearch queries and shapes the results for the UI
class PaperSearch(es: EsClient, index: String) {
  import Json._

  // Fields returned for each search result (versions only comes with /paper)
  private val ResultFields = Seq(
    "id", "title", "abstract", "authors", "authors_list", "categories",
    "primary_category", "archive", "year", "submitted_at", "update_date", "doi"
  )

  // Elasticsearch does not return results after this position by default
  private val MaxWindow = 10000

  // Matches new ids (0704.0006, 2305.18091v2) and old ids (hep-th/9901001)
  private val ArxivId =
    """^(\d{4}\.\d{4,5}|[a-z\-]+(\.[A-Za-z]{2})?/\d{7})(v\d+)?$""".r.pattern

  private def escapeHtml(s: String): String =
    s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")

  // Which Elasticsearch fields (with their weights) each choice searches
  private def textFields(field: String): Seq[String] = field match {
    case "title"    => Seq("title")
    case "abstract" => Seq("abstract")
    case "author"   => Seq("authors")
    // Title counts the most, then authors, then the abstract
    case _          => Seq("title^3", "abstract", "authors^2")
  }

  // The text match (or id match, or all papers) plus the category and year filters.
  // field is what the user picked in "Search in": all, title, abstract, author or id.
  def buildQuery(query: String, categories: Seq[String],
                 yearFrom: Option[Int], yearTo: Option[Int], field: String = "all"): ObjectNode = {
    val text = Option(query).getOrElse("").trim

    val must =
      if (text.nonEmpty && (field == "id" || (field == "all" && ArxivId.matcher(text).matches()))) {
        // An arXiv id (chosen or typed), so look for that exact paper (without the version)
        arr(obj("term" -> obj("id" -> txt(text.replaceAll("v\\d+$", "")))))
      } else if (text.nonEmpty) {
        arr(obj("multi_match" -> obj(
          "query" -> txt(text),
          "fields" -> arr(textFields(field).map(txt): _*),
          "type" -> txt("best_fields"),
          "minimum_should_match" -> txt("75%"))))
      } else {
        arr(obj("match_all" -> obj()))
      }

    val filters = arr()
    if (categories.nonEmpty)
      filters.add(obj("terms" -> obj("categories" -> arr(categories.map(txt): _*))))
    if (yearFrom.nonEmpty || yearTo.nonEmpty) {
      val bounds = obj()
      yearFrom.foreach(y => bounds.set[JsonNode]("gte", num(y)))
      yearTo.foreach(y => bounds.set[JsonNode]("lte", num(y)))
      filters.add(obj("range" -> obj("year" -> bounds)))
    }

    obj("bool" -> obj("must" -> must, "filter" -> filters))
  }

  // The three sort options of the search page
  private def sortClause(sort: String): ArrayNode = sort match {
    case "newest" => arr(obj("submitted_at" -> txt("desc")), obj("id" -> txt("asc")))
    case "oldest" => arr(obj("submitted_at" -> txt("asc")), obj("id" -> txt("asc")))
    case _        => arr(txt("_score"), obj("submitted_at" -> txt("desc")))
  }

  // Turns one Elasticsearch hit into a paper object for the UI
  private def toPaper(hit: JsonNode): ObjectNode = {
    val paper = hit.path("_source").deepCopy[ObjectNode]()
    paper.set[JsonNode]("score", hit.path("_score"))

    val highlight = hit.path("highlight")
    val title = paper.path("title").asText("")
    val abstractText = paper.path("abstract").asText("").replace("\n", " ").trim

    // title_html and snippet_html already have <mark> tags around the matched words
    paper.put("title_html",
      if (highlight.has("title")) highlight.path("title").path(0).asText() else escapeHtml(title))
    paper.put("snippet_html",
      if (highlight.has("abstract")) highlight.path("abstract").path(0).asText().replace("\n", " ")
      else escapeHtml(abstractText.take(250)) + (if (abstractText.length > 250) "..." else ""))
    paper
  }

  def search(query: String, categories: Seq[String], yearFrom: Option[Int], yearTo: Option[Int],
             sort: String, pageIn: Int, sizeIn: Int, field: String = "all"): ObjectNode = {
    val size = math.max(1, math.min(sizeIn, 50))
    val page = math.max(1, math.min(pageIn, MaxWindow / size))

    val body = obj(
      "query" -> buildQuery(query, categories, yearFrom, yearTo, field),
      "sort" -> sortClause(sort),
      "from" -> num((page - 1).toLong * size),
      "size" -> num(size),
      "track_total_hits" -> BooleanNode.TRUE,
      "_source" -> arr(ResultFields.map(txt): _*),
      "highlight" -> obj(
        "encoder" -> txt("html"),
        "pre_tags" -> arr(txt("<mark>")),
        "post_tags" -> arr(txt("</mark>")),
        "fields" -> obj(
          "title" -> obj("number_of_fragments" -> num(0)),
          "abstract" -> obj("fragment_size" -> num(250), "number_of_fragments" -> num(1)))))

    val reply = es.request("POST", s"/$index/_search", Some(body))
    val papers = arr()
    reply.path("hits").path("hits").elements().asScala.foreach(hit => papers.add(toPaper(hit)))

    obj(
      "total" -> num(reply.path("hits").path("total").path("value").asLong()),
      "took_ms" -> num(reply.path("took").asLong()),
      "page" -> num(page),
      "size" -> num(size),
      "results" -> papers)
  }

  // Full record of one paper (with versions)
  def getPaper(id: String): ObjectNode = {
    val body = obj("query" -> obj("term" -> obj("id" -> txt(id.trim))), "size" -> num(1))
    val hits = es.request("POST", s"/$index/_search", Some(body)).path("hits").path("hits")
    if (hits.size() == 0) throw new NotFound(s"No paper with id '${id.trim}'")
    hits.get(0).path("_source").deepCopy[ObjectNode]()
  }

  // The most recently submitted papers, optionally for one category
  def recent(limit: Int, category: Option[String]): ObjectNode =
    search("", category.toSeq, None, None, "newest", 1, limit)

  // The biggest primary categories with their number of papers
  def categoryCounts(limit: Int): ObjectNode = {
    val body = obj(
      "size" -> num(0),
      "aggs" -> obj("categories" -> obj(
        "terms" -> obj("field" -> txt("primary_category"), "size" -> num(limit)))))
    val reply = es.request("POST", s"/$index/_search", Some(body))
    val list = arr()
    reply.path("aggregations").path("categories").path("buckets").elements().asScala.foreach { bucket =>
      list.add(obj("category" -> txt(bucket.path("key").asText()),
                   "count" -> num(bucket.path("doc_count").asLong())))
    }
    obj("categories" -> list)
  }

  // First and last year in the index (for the year filter)
  def years(): ObjectNode = {
    val body = obj("size" -> num(0), "aggs" -> obj("years" -> obj("stats" -> obj("field" -> txt("year")))))
    val stats = es.request("POST", s"/$index/_search", Some(body)).path("aggregations").path("years")
    obj("min" -> num(stats.path("min").asLong()), "max" -> num(stats.path("max").asLong()))
  }
}
