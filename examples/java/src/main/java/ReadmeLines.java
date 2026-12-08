import org.apache.spark.api.java.function.FilterFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.SparkSession;

public class ReadmeLines {
    public static void main(String[] args) {
        if (args.length != 1) {
            throw new IllegalArgumentException("入力ファイルを一つ指定してください");
        }
        SparkSession spark = SparkSession.builder().appName("ReadmeLines").getOrCreate();
        try {
            Dataset<String> lines = spark.read().textFile(args[0]).cache();
            for (String letter : new String[]{"a", "b"}) {
                FilterFunction<String> contains = line -> line.contains(letter);
                System.out.println(letter + " " + lines.filter(contains).count());
            }
        } finally {
            spark.stop();
        }
    }
}
