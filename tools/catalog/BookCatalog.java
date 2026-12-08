package bookshop;

import java.util.Map;
import org.apache.spark.sql.connector.catalog.SharedTablesInMemoryRowLevelOperationTableCatalog;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;

/** 各 Spark セッションで実習用の名前空間を用意する。表は同一 JVM 内で共有する。 */
public final class BookCatalog extends SharedTablesInMemoryRowLevelOperationTableCatalog {
    @Override
    public void initialize(String name, CaseInsensitiveStringMap options) {
        super.initialize(name, options);
        String[] ns = {"default"};
        if (!namespaceExists(ns)) {
            createNamespace(ns, Map.of());
        }
    }
}
