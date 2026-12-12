import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.jdk.CollectionConverters._

case class IndexedPaper(paperId: String, archive: String, signature: Seq[Long], shingles: Set[String])

trait LshIndex {
  def indexName: String
  def indexedPapers: Long
  def papers(ids: Seq[String]): Map[String, IndexedPaper]
  def bucketSizes(keys: Seq[String]): Map[String, Int]
  def bucketMembers(keys: Seq[String]): Map[String, Seq[String]]
}

class EsLshIndex(es: EsClient, val indexName: String, val indexedPapers: Long) extends LshIndex {
  import Json._

  private val MgetBatch = 1000

  private def foundDocs(index: String, ids: Seq[String], fields: String): Seq[JsonNode] =
    ids.grouped(MgetBatch).toSeq.flatMap { batch =>
      es.request("POST", s"/$index/_mget?_source_includes=$fields", Some(obj("ids" -> arr(batch.map(txt): _*))))
        .path("docs").asScala.toSeq
        .filter(_.path("found").asBoolean(false))
    }

  private def strings(node: JsonNode): Seq[String] = node.asScala.map(_.asText()).toSeq

  def papers(ids: Seq[String]): Map[String, IndexedPaper] =
    foundDocs(SimilarPapersIndex.papersIndex(indexName), ids, "archive,signature,shingles").map { doc =>
      val source = doc.path("_source")
      val paperId = doc.path("_id").asText()
      paperId -> IndexedPaper(
        paperId,
        source.path("archive").asText(),
        source.path("signature").asScala.map(_.asLong()).toSeq,
        strings(source.path("shingles")).toSet
      )
    }.toMap

  def bucketSizes(keys: Seq[String]): Map[String, Int] =
    foundDocs(SimilarPapersIndex.bucketsIndex(indexName), keys, "size")
      .map(doc => doc.path("_id").asText() -> doc.path("_source").path("size").asInt())
      .toMap

  def bucketMembers(keys: Seq[String]): Map[String, Seq[String]] =
    foundDocs(SimilarPapersIndex.bucketsIndex(indexName), keys, "paper_ids")
      .map(doc => doc.path("_id").asText() -> strings(doc.path("_source").path("paper_ids")))
      .toMap
}

object EsLshIndex {

  def open(es: EsClient, indexName: String): EsLshIndex = {
    def meta(index: String): JsonNode =
      try SimilarPapersIndex.storedMeta(es, index)
      catch {
        case e: EsError =>
          val reason =
            if (e.getMessage.contains("index_not_found_exception")) s"Elasticsearch index '$index' not found"
            else e.getMessage.take(160)
          throw new Unavailable(s"Full-corpus similar papers index '$indexName' is not available ($reason)")
      }

    val papersMeta  = meta(SimilarPapersIndex.papersIndex(indexName))
    val bucketsMeta = meta(SimilarPapersIndex.bucketsIndex(indexName))
    val statuses    = Seq(papersMeta, bucketsMeta).map(_.path("status").asText("missing"))

    if (statuses.exists(_ != "complete"))
      throw new Unavailable(s"Full-corpus similar papers index '$indexName' is not complete " +
        s"(papers: ${statuses.head}, buckets: ${statuses(1)}). Build it with SimilarPapersIndex")
    if (papersMeta.path("build_config") != bucketsMeta.path("build_config"))
      throw new Unavailable(s"Full-corpus similar papers index '$indexName' mixes two builds. Rebuild it with SimilarPapersIndex")
    if (papersMeta.path("build_config").path("hash_config") != SimilarPapersIndex.normalized(SimilarPapersIndex.hashConfig))
      throw new Unavailable(s"Full-corpus similar papers index '$indexName' was built with other hash settings. Rebuild it")

    new EsLshIndex(es, indexName, papersMeta.path("counts").path("indexed_papers").asLong())
  }
}

class FullCorpusSimilarPapers(indexName: String, maxBucketSize: Int, openIndex: () => LshIndex) extends SimilarPapersSource {
  import Json._
  import FullCorpusSimilarPapers._

  val mode = Mode

  @volatile private var openedIndex: Option[LshIndex] = None

  private def lshIndex(): LshIndex =
    openedIndex.getOrElse(synchronized {
      openedIndex.getOrElse {
        val index = openIndex()
        openedIndex = Some(index)
        index
      }
    })

  def status: ObjectNode = {
    val described = obj("mode" -> txt(mode), "index" -> txt(indexName), "max_bucket_size" -> num(maxBucketSize))
    try {
      val index = lshIndex()
      described.set[JsonNode]("available", bool(true))
      described.set[JsonNode]("indexed_papers", num(index.indexedPapers))
    } catch {
      case e @ (_: Unavailable | _: EsError) =>
        described.set[JsonNode]("available", bool(false))
        described.set[JsonNode]("error", txt(e.getMessage))
    }
    described
  }

  def similarTo(paperId: String): ObjectNode = {
    val index  = lshIndex()
    val query  = index.papers(Seq(paperId)).get(paperId)
    val lookup = query.map(findNeighbors(index, _, maxBucketSize, SimilarPapers.MaxNeighbors)).getOrElse(Lookup(Seq.empty, 0, 0, 0))

    obj(
      "paper_id"       -> txt(paperId),
      "mode"           -> txt(mode),
      "indexed"        -> bool(query.isDefined),
      "indexed_papers" -> num(index.indexedPapers),
      "neighbors"      -> arr(lookup.neighbors.map(SimilarPapersLookup.neighborJson): _*),
      "lookup"         -> obj(
        "bucket_hits"     -> num(lookup.bucketHits),
        "candidates"      -> num(lookup.candidates),
        "skipped_buckets" -> num(lookup.skippedBuckets),
        "max_bucket_size" -> num(maxBucketSize)
      )
    )
  }
}

object FullCorpusSimilarPapers {
  import SimilarPapersLookup.Neighbor

  val Mode = "full_corpus"
  val DefaultMaxBucketSize = 2000

  case class Lookup(neighbors: Seq[Neighbor], bucketHits: Int, candidates: Int, skippedBuckets: Int)

  private val byScoreThenId: Ordering[(String, Double)] =
    Ordering.by[(String, Double), (Double, String)] { case (neighborId, similarity) => (-similarity, neighborId) }(
      Ordering.Tuple2(Ordering.Double.TotalOrdering, Ordering.String))

  def bucketKey(archive: String, hashTable: Int, bucket: Long): String = s"$archive|$hashTable|$bucket"

  def bucketKeys(paper: IndexedPaper): Seq[String] =
    paper.signature.zipWithIndex.map { case (bucket, hashTable) => bucketKey(paper.archive, hashTable, bucket) }

  def candidateIds(queryId: String, bucketHits: Seq[String]): Seq[String] =
    bucketHits.filterNot(_ == queryId).distinct

  def jaccardSimilarity(shinglesA: Set[String], shinglesB: Set[String]): Double = {
    val intersectionSize = shinglesA.count(shinglesB.contains)
    val unionSize        = shinglesA.size + shinglesB.size - intersectionSize
    intersectionSize.toDouble / unionSize
  }

  def rankNeighbors(queryId: String, scoredCandidates: Seq[(String, Double)], maxNeighbors: Int): Seq[Neighbor] =
    scoredCandidates
      .filter { case (_, similarity) => similarity > 0 }
      .sorted(byScoreThenId)
      .take(maxNeighbors)
      .zipWithIndex
      .map { case ((neighborId, similarity), position) => Neighbor(queryId, neighborId, position + 1, similarity) }

  def findNeighbors(index: LshIndex, query: IndexedPaper, maxBucketSize: Int, maxNeighbors: Int): Lookup = {
    val queryBuckets  = bucketKeys(query)
    val bucketSizes   = index.bucketSizes(queryBuckets)
    val (usedBuckets, skippedBuckets) = queryBuckets
      .filter(bucketSizes.contains)
      .partition(bucket => maxBucketSize <= 0 || bucketSizes(bucket) <= maxBucketSize)

    val bucketMembers = index.bucketMembers(usedBuckets)
    val bucketHits    = usedBuckets.flatMap(bucket => bucketMembers.getOrElse(bucket, Seq.empty)).filterNot(_ == query.paperId)
    val candidates    = candidateIds(query.paperId, bucketHits)
    val shingleSets   = index.papers(candidates)

    val scoredCandidates = candidates.flatMap { candidateId =>
      shingleSets.get(candidateId).map(candidate => candidateId -> jaccardSimilarity(query.shingles, candidate.shingles))
    }

    Lookup(rankNeighbors(query.paperId, scoredCandidates, maxNeighbors), bucketHits.size, candidates.size, skippedBuckets.size)
  }
}
