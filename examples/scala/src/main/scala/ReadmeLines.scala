import org.apache.spark.sql.SparkSession

object ReadmeLines {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "入力ファイルを一つ指定してください")
    val spark = SparkSession.builder().appName("ReadmeLines").getOrCreate()
    try {
      val lines = spark.read.textFile(args(0)).cache()
      for (letter <- Seq("a", "b")) {
        val hits = lines.filter(line => line.contains(letter)).count()
        println(s"$letter $hits")
      }
    } finally {
      spark.stop()
    }
  }
}
