import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.SparkSession

class SimilarPapersLookup(resultsPath: String, neighborsByPaper: Option[Map[String, Seq[SimilarPapersLookup.Neighbor]]]) {
  import Json._
  import SimilarPapersLookup.Neighbor

  private def toJson(neighbor: Neighbor): ObjectNode =
    obj(
      "neighbor_id" -> txt(neighbor.neighbor_id),
      "rank"        -> num(neighbor.rank),
      "similarity"  -> dbl(neighbor.similarity)
    )

  def similarTo(paperId: String): ObjectNode = neighborsByPaper match {
    case None =>
      throw new Unavailable(s"Similar papers results are not available at $resultsPath")
    case Some(byPaper) =>
      val neighbors = byPaper.getOrElse(paperId, Seq.empty)
      obj("paper_id" -> txt(paperId), "neighbors" -> arr(neighbors.map(toJson): _*))
  }
}

object SimilarPapersLookup {

  case class Neighbor(paper_id: String, neighbor_id: String, rank: Int, similarity: Double)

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
        println(s"Similar papers: loaded neighbors for ${byPaper.size} papers from $resultsPath")
        Some(byPaper)
      } catch {
        case e: Exception =>
          println(s"Similar papers: cannot load $resultsPath (${e.getMessage})")
          None
      } finally {
        spark.stop()
      }

    new SimilarPapersLookup(resultsPath, neighborsByPaper)
  }
}
