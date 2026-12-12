import org.scalatest.funsuite.AnyFunSuite

class FixtureLshIndex(fixturePapers: Seq[IndexedPaper]) extends LshIndex {
  import FullCorpusSimilarPapers.bucketKeys

  val indexName = "fixture"
  val indexedPapers: Long = fixturePapers.size.toLong

  private val papersById = fixturePapers.map(paper => paper.paperId -> paper).toMap

  private val sharedBuckets: Map[String, Seq[String]] =
    fixturePapers
      .flatMap(paper => bucketKeys(paper).map(_ -> paper.paperId))
      .groupBy { case (bucket, _) => bucket }
      .map { case (bucket, entries) => bucket -> entries.map { case (_, paperId) => paperId }.sorted }
      .filter { case (_, paperIds) => paperIds.size >= 2 }

  def papers(ids: Seq[String]): Map[String, IndexedPaper] = ids.flatMap(id => papersById.get(id).map(id -> _)).toMap

  def bucketSizes(keys: Seq[String]): Map[String, Int] =
    keys.flatMap(key => sharedBuckets.get(key).map(key -> _.size)).toMap

  def bucketMembers(keys: Seq[String]): Map[String, Seq[String]] =
    keys.flatMap(key => sharedBuckets.get(key).map(key -> _)).toMap
}

class FullCorpusSimilarPapersSpec extends AnyFunSuite {
  import FullCorpusSimilarPapers._

  private def paper(id: String, archive: String, signature: Seq[Long], shingles: String*): IndexedPaper =
    IndexedPaper(id, archive, signature, shingles.toSet)

  private val query      = paper("q", "cs", Seq(10, 20, 30, 40, 50), "a b", "b c", "c d", "d e")
  private val twoBuckets = paper("n1", "cs", Seq(10, 20, 31, 41, 51), "a b", "b c", "c d")
  private val tieLow     = paper("n2", "cs", Seq(11, 21, 30, 42, 52), "a b", "x y")
  private val tieHigh    = paper("n3", "cs", Seq(12, 22, 30, 43, 53), "b c", "x z")
  private val noOverlap  = paper("n4", "cs", Seq(13, 23, 33, 40, 54), "p q", "q r")
  private val otherArch  = paper("m1", "math", Seq(10, 20, 30, 40, 50), "a b", "b c", "c d", "d e")
  private val lonely     = paper("solo", "cs", Seq(90, 91, 92, 93, 94), "a b", "b c")

  private val fixture = new FixtureLshIndex(Seq(query, twoBuckets, tieLow, tieHigh, noOverlap, otherArch, lonely))

  private def neighborsOf(paperId: String, maxBucketSize: Int = 0): Lookup =
    findNeighbors(fixture, fixture.papers(Seq(paperId))(paperId), maxBucketSize, 5)

  test("bucket keys carry archive, hash table and bucket") {
    assert(bucketKeys(query) == Seq("cs|0|10", "cs|1|20", "cs|2|30", "cs|3|40", "cs|4|50"))
  }

  test("only papers from the same archive become neighbors") {
    assert(!neighborsOf("q").neighbors.map(_.neighbor_id).contains("m1"))
    assert(neighborsOf("m1").neighbors.isEmpty)
  }

  test("duplicate bucket hits are scored once") {
    val lookup = neighborsOf("q")
    assert(lookup.bucketHits == 5)
    assert(lookup.candidates == 4)
    assert(lookup.neighbors.count(_.neighbor_id == "n1") == 1)
  }

  test("the query paper is never its own neighbor") {
    assert(fixture.bucketMembers(Seq("cs|0|10"))("cs|0|10").contains("q"))
    assert(!neighborsOf("q").neighbors.map(_.neighbor_id).contains("q"))
  }

  test("scores are exact Jaccard on the original shingles") {
    val scores = neighborsOf("q").neighbors.map(n => n.neighbor_id -> n.similarity).toMap
    assert(scores("n1") == 3.0 / 4)
    assert(scores("n2") == 1.0 / 5)
    assert(scores("n3") == 1.0 / 5)
    assert(jaccardSimilarity(Set("a", "b"), Set("b", "c")) == 1.0 / 3)
  }

  test("zero scores are dropped and ranks are by score, then neighbor id") {
    val neighbors = neighborsOf("q").neighbors
    assert(neighbors.map(_.neighbor_id) == Seq("n1", "n2", "n3"))
    assert(neighbors.map(_.rank) == Seq(1, 2, 3))
    assert(neighbors.forall(_.paper_id == "q"))
  }

  test("ranking keeps at most five neighbors in a fixed order") {
    val scored = Seq("e" -> 0.5, "d" -> 0.5, "c" -> 0.9, "b" -> 0.1, "a" -> 0.5, "f" -> 0.2, "g" -> 0.0)
    val ranked = rankNeighbors("q", scored, 5)
    assert(ranked.map(_.neighbor_id) == Seq("c", "a", "d", "e", "f"))
    assert(rankNeighbors("q", scored.reverse, 5) == ranked)
  }

  test("a paper that shares no bucket gets an empty result") {
    val lookup = neighborsOf("solo")
    assert(lookup.neighbors.isEmpty && lookup.bucketHits == 0 && lookup.candidates == 0)
  }

  test("buckets above the cap are skipped and reported") {
    val lookup = neighborsOf("q", maxBucketSize = 2)
    assert(lookup.skippedBuckets == 1)
    assert(lookup.neighbors.map(_.neighbor_id) == Seq("n1"))
  }

  test("a paper that is not indexed gets indexed = false and no neighbors") {
    val similar = new FullCorpusSimilarPapers("fixture", 0, () => fixture)
    val response = similar.similarTo("missing")
    assert(response.path("mode").asText() == Mode)
    assert(!response.path("indexed").asBoolean())
    assert(response.path("neighbors").size() == 0)
  }

  test("an unavailable index is reported, and is opened once it becomes available") {
    var available = false
    val similar = new FullCorpusSimilarPapers("fixture", 0, () =>
      if (available) fixture else throw new Unavailable("Full-corpus similar papers index 'fixture' is not available"))

    assertThrows[Unavailable](similar.similarTo("q"))
    assert(!similar.status.path("available").asBoolean())

    available = true
    val response = similar.similarTo("q")
    assert(response.path("indexed").asBoolean())
    assert(response.path("neighbors").get(0).path("neighbor_id").asText() == "n1")
    assert(similar.status.path("available").asBoolean())
  }
}
