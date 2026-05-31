package lab.twitter

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.LabelPropagation
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession

import scala.util.Try

object GraphAnalytics {
  final case class Config(
      edges: String = "/data/processed/edges_clean.tsv",
      sentiment: String = "/data/sentiment_seeds.tsv",
      out: String = "/data/results",
      communityIters: Int = 8,
      sentimentIters: Int = 10,
      topK: Int = 20,
      damping: Double = 0.85
  )

  def main(args: Array[String]): Unit = {
    val config = parseArgs(args)
    val spark = SparkSession.builder().appName("Twitter/X GraphX Analytics").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    val fs = FileSystem.get(sc.hadoopConfiguration)
    deleteIfExists(fs, new Path(config.out))

    val edgePairs: RDD[(VertexId, VertexId)] = sc.textFile(config.edges)
      .flatMap(parseEdge)
      .filter { case (src, dst) => src != dst }
      .distinct()
      .cache()

    val edgeCount = edgePairs.count()
    if (edgeCount == 0) {
      throw new IllegalArgumentException(s"No valid edges found at ${config.edges}")
    }

    val vertexIds = edgePairs.flatMap { case (src, dst) => Iterator(src, dst) }.distinct().cache()
    val vertexCount = vertexIds.count()
    val vertices: RDD[(VertexId, Double)] = vertexIds.map(id => (id, 0.0))
    val graphEdges: RDD[Edge[Double]] = edgePairs.map { case (src, dst) => Edge(src, dst, 1.0) }
    val followGraph = Graph(vertices, graphEdges).cache()

    val inDegrees: RDD[(VertexId, Long)] = followGraph.inDegrees.mapValues(_.toLong).cache()
    val outDegrees: RDD[(VertexId, Long)] = followGraph.outDegrees.mapValues(_.toLong).cache()

    // PageRank on follower -> followed edges ranks highly-followed / well-connected users.
    val pageRank: RDD[(VertexId, Double)] = followGraph.pageRank(0.0001).vertices.cache()

    // Community detection normally treats social follow links as undirected membership signals.
    val undirectedPairs = edgePairs.flatMap { case (src, dst) => Iterator((src, dst), (dst, src)) }.distinct()
    val undirectedGraph = Graph(vertices, undirectedPairs.map { case (src, dst) => Edge(src, dst, 1.0) }).cache()
    val communities: RDD[(VertexId, Long)] = LabelPropagation.run(undirectedGraph, config.communityIters)
      .vertices
      .mapValues(_.toLong)
      .cache()

    val seedScores: RDD[(VertexId, Double)] = readSentimentSeeds(sc, fs, config.sentiment).cache()
    val seedCount = seedScores.count()

    // Influence/sentiment direction is followed -> follower, because a user can influence followers.
    val influenceEdges = edgePairs.map { case (follower, followed) => Edge(followed, follower, 1.0) }
    val initialSentimentVertices = vertexIds
      .map(id => (id, 0.0))
      .leftOuterJoin(seedScores)
      .mapValues { case (_, seedOpt) => seedOpt.getOrElse(0.0) }

    var sentimentGraph = Graph(initialSentimentVertices, influenceEdges).cache()
    for (_ <- 1 to config.sentimentIters) {
      val incomingAverage: RDD[(VertexId, Double)] = sentimentGraph.aggregateMessages[(Double, Int)](
        triplet => triplet.sendToDst((triplet.srcAttr, 1)),
        (a, b) => (a._1 + b._1, a._2 + b._2)
      ).mapValues { value: (Double, Int) =>
      val (sum, count) = value
      sum / count.toDouble
      }

      val nextVertices = sentimentGraph.vertices
        .leftOuterJoin(incomingAverage)
        .leftOuterJoin(seedScores)
        .mapValues { case ((oldScore, avgOpt), seedOpt) =>
          seedOpt.getOrElse(clamp(config.damping * avgOpt.getOrElse(0.0) + (1.0 - config.damping) * oldScore))
        }

      val previousGraph = sentimentGraph
      sentimentGraph = Graph(nextVertices, influenceEdges).cache()
      sentimentGraph.vertices.count() // materialize the iteration before unpersisting the old one
      previousGraph.unpersist(blocking = false)
    }
    val sentimentScores = sentimentGraph.vertices.cache()

    val base: RDD[(VertexId, Double)] = vertexIds.map(id => (id, 0.0))
    val prJoined = base.leftOuterJoin(pageRank).mapValues { case (_, prOpt) => prOpt.getOrElse(0.0) }
    val inJoined = prJoined.leftOuterJoin(inDegrees).mapValues { case (pr, inOpt) => (pr, inOpt.getOrElse(0L)) }
    val outJoined = inJoined.leftOuterJoin(outDegrees).mapValues { case ((pr, in), outOpt) => (pr, in, outOpt.getOrElse(0L)) }
    val commJoined = outJoined.leftOuterJoin(communities).mapValues { case ((pr, in, out), commOpt) => (pr, in, out, commOpt.getOrElse(0L)) }
    val nodeMetrics: RDD[(VertexId, Double, Long, Long, Long, Double)] = commJoined
      .leftOuterJoin(sentimentScores)
      .map { case (id, ((pr, in, out, comm), sentOpt)) => (id, pr, in, out, comm, sentOpt.getOrElse(0.0)) }
      .cache()

    saveRdd(
      sc,
      s"${config.out}/nodes",
      "user_id\tpagerank\tin_degree\tout_degree\tcommunity\tsentiment",
      nodeMetrics.map { case (id, pr, in, out, comm, sent) =>
        f"$id%d\t$pr%.10f\t$in%d\t$out%d\t$comm%d\t$sent%.6f"
      }
    )

    saveRdd(
      sc,
      s"${config.out}/edges",
      "src\tdst",
      edgePairs.map { case (src, dst) => s"$src\t$dst" }
    )

    val influencerRows = nodeMetrics
      .sortBy(row => (-row._2, -row._3, row._1))
      .take(config.topK)
      .map { case (id, pr, in, out, comm, sent) => f"$id%d\t$pr%.10f\t$in%d\t$out%d\t$comm%d\t$sent%.6f" }
    saveLocalLines(sc, s"${config.out}/influencers", "user_id\tpagerank\tin_degree\tout_degree\tcommunity\tsentiment", influencerRows)

    val communityRows = communities
      .map { case (_, comm) => (comm, 1L) }
      .reduceByKey(_ + _)
      .sortBy { case (_, size) => -size }
      .map { case (comm, size) => s"$comm\t$size" }
    saveRdd(sc, s"${config.out}/communities", "community\tsize", communityRows)

    val positiveRows = nodeMetrics
      .sortBy(row => (-row._6, row._1))
      .take(config.topK)
      .map { case (id, pr, in, out, comm, sent) => f"$id%d\t$sent%.6f\t$pr%.10f\t$in%d\t$comm%d" }
    saveLocalLines(sc, s"${config.out}/sentiment_positive", "user_id\tsentiment\tpagerank\tin_degree\tcommunity", positiveRows)

    val negativeRows = nodeMetrics
      .sortBy(row => (row._6, row._1))
      .take(config.topK)
      .map { case (id, pr, in, out, comm, sent) => f"$id%d\t$sent%.6f\t$pr%.10f\t$in%d\t$comm%d" }
    saveLocalLines(sc, s"${config.out}/sentiment_negative", "user_id\tsentiment\tpagerank\tin_degree\tcommunity", negativeRows)

    val summary = Seq(
      "metric\tvalue",
      s"vertices\t$vertexCount",
      s"edges\t$edgeCount",
      s"sentiment_seed_users\t$seedCount",
      s"community_iterations\t${config.communityIters}",
      s"sentiment_iterations\t${config.sentimentIters}",
      s"edge_direction\tfollower_follows_followed",
      s"sentiment_flow_direction\tfollowed_to_follower"
    )
    saveLocalLines(sc, s"${config.out}/summary", summary.head, summary.tail)

    println("\n=== Twitter/X GraphX Analytics complete ===")
    println(s"Results written to: ${config.out}")
    println(s"Vertices: $vertexCount")
    println(s"Edges: $edgeCount")
    println(s"Sentiment seed users: $seedCount")
    println("Top influencer rows are in results/influencers/part-*.\n")

    spark.stop()
  }

  def parseEdge(line: String): Option[(Long, Long)] = {
    val s = line.trim
    if (s.isEmpty || s.startsWith("#") || s.startsWith("%")) return None
    val parts = s.replace(',', '\t').split("\\s+")
    if (parts.length < 2) return None
    for {
      src <- Try(parts(0).toLong).toOption
      dst <- Try(parts(1).toLong).toOption
    } yield (src, dst)
  }

  def parseSentiment(line: String): Option[(Long, Double)] = {
    val s = line.trim
    if (s.isEmpty || s.startsWith("#") || s.startsWith("%")) return None
    val parts = s.replace(',', '\t').split("\\s+")
    if (parts.length < 2) return None
    for {
      id <- Try(parts(0).toLong).toOption
      score <- Try(parts(1).toDouble).toOption
    } yield (id, clamp(score))
  }

  def readSentimentSeeds(sc: org.apache.spark.SparkContext, fs: FileSystem, path: String): RDD[(VertexId, Double)] = {
    val p = new Path(path)
    if (!fs.exists(p)) sc.emptyRDD[(VertexId, Double)]
    else sc.textFile(path).flatMap(parseSentiment).reduceByKey((_, latest) => latest)
  }

  def clamp(x: Double): Double = math.max(-1.0, math.min(1.0, x))

  def saveRdd(sc: org.apache.spark.SparkContext, path: String, header: String, rows: RDD[String]): Unit = {
    sc.parallelize(Seq(header)).union(rows).coalesce(1).saveAsTextFile(path)
  }

  def saveLocalLines(sc: org.apache.spark.SparkContext, path: String, header: String, rows: Seq[String]): Unit = {
    sc.parallelize(header +: rows).coalesce(1).saveAsTextFile(path)
  }

  def deleteIfExists(fs: FileSystem, path: Path): Unit = {
    if (fs.exists(path)) fs.delete(path, true)
  }

  def parseArgs(args: Array[String]): Config = {
    var c = Config()
    var i = 0
    while (i < args.length) {
      args(i) match {
        case "--edges" => c = c.copy(edges = args(i + 1)); i += 2
        case "--sentiment" => c = c.copy(sentiment = args(i + 1)); i += 2
        case "--out" => c = c.copy(out = args(i + 1)); i += 2
        case "--community-iters" => c = c.copy(communityIters = args(i + 1).toInt); i += 2
        case "--sentiment-iters" => c = c.copy(sentimentIters = args(i + 1).toInt); i += 2
        case "--top-k" => c = c.copy(topK = args(i + 1).toInt); i += 2
        case "--damping" => c = c.copy(damping = args(i + 1).toDouble); i += 2
        case "--help" | "-h" =>
          println("Usage: spark-submit --class lab.twitter.GraphAnalytics <jar> [--edges path] [--sentiment path] [--out path]")
          sys.exit(0)
        case unknown =>
          throw new IllegalArgumentException(s"Unknown or incomplete argument: $unknown")
      }
    }
    c
  }
}
