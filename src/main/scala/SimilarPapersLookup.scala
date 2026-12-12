import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.SparkSession

trait SimilarPapersSource {
  def mode: String
  def status: ObjectNode
  def similarTo(paperId: String): ObjectNode
}

class SimilarPapersLookup(resultsPath: String, neighborsByPaper: Option[Map[String, Seq[SimilarPapersLookup.Neighbor]]])
    extends SimilarPapersSource {
  import Json._
  import SimilarPapersLookup.neighborJson

  val mode = SimilarPapersLookup.Mode

  def status: ObjectNode =
    obj(
      "mode"      -> txt(mode),
      "available" -> bool(neighborsByPaper.isDefined),
      "papers"    -> num(neighborsByPaper.map(_.size.toLong).getOrElse(0L)),
      "source"    -> txt(resultsPath)
    )

  def similarTo(paperId: String): ObjectNode = neighborsByPaper match {
    case None =>
      throw new Unavailable(s"Similar papers results are not available at $resultsPath")
    case Some(byPaper) =>
      val neighbors = byPaper.getOrElse(paperId, Seq.empty)
      obj("paper_id" -> txt(paperId), "mode" -> txt(mode), "neighbors" -> arr(neighbors.map(neighborJson): _*))
  }
}

object SimilarPapersLookup {
  import Json._

  val Mode = "precomputed"

  case class Neighbor(paper_id: String, neighbor_id: String, rank: Int, similarity: Double)

  def neighborJson(neighbor: Neighbor): ObjectNode =
    obj(
      "neighbor_id" -> txt(neighbor.neighbor_id),
      "rank"        -> num(neighbor.rank),
      "similarity"  -> dbl(neighbor.similarity)
    )

  def readNeighbors(spark: SparkSession, resultsPath: String): Array[Neighbor] = {
    import spark.implicits._

    spark.read
      .parquet(resultsPath)
      .as[Neighbor]
      .collect()
  }

  def groupByPaper(neighbors: Array[Neighbor]): Map[String, Seq[Neighbor]] =
    neighbors
      .groupBy(_.paper_id)
      .map { case (paperId, paperNeighbors) => paperId -> paperNeighbors.sortBy(_.rank).toSeq }

  def load(resultsPath: String): SimilarPapersLookup = {
    val spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("Load similar papers")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    val neighborsByPaper =
      try {
        val byPaper = groupByPaper(readNeighbors(spark, resultsPath))
        println(s"Similar papers: precomputed mode, loaded neighbors for ${byPaper.size} papers from $resultsPath")
        Some(byPaper)
      } catch {
        case e: Exception =>
          println(s"Similar papers: precomputed mode, cannot load $resultsPath (${e.getMessage})")
          None
      } finally {
        spark.stop()
      }

    new SimilarPapersLookup(resultsPath, neighborsByPaper)
  }
}
