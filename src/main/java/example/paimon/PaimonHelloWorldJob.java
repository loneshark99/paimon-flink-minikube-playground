package example.paimon;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.TableResult;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PaimonHelloWorldJob {
    private static final Logger LOG = LoggerFactory.getLogger(PaimonHelloWorldJob.class);

    public static void main(String[] args) throws Exception {
        String warehouse = args.length > 0 ? args[0] : "file:///opt/flink/paimon-warehouse";
        boolean batchOnly = args.length > 1 && "--batch-only".equalsIgnoreCase(args[1]);

        if (batchOnly) {
            runBatchSmokeTest(warehouse);
            return;
        }

        LOG.info("Starting Apache Paimon Hello World Streaming Job (warehouse={})", warehouse);

        Configuration conf = new Configuration();
        conf.setString("pipeline.name", "Paimon Hello World - Streaming Lakehouse");
        conf.setString("execution.checkpointing.interval", "10 s");
        EnvironmentSettings settings = EnvironmentSettings.newInstance()
                .inStreamingMode()
                .withConfiguration(conf)
                .build();
        TableEnvironment tEnv = TableEnvironment.create(settings);

        tEnv.executeSql(
                "CREATE CATALOG paimon_cat WITH ("
                        + "  'type' = 'paimon',"
                        + "  'warehouse' = '" + warehouse + "'"
                        + ")"
        );
        tEnv.executeSql("USE CATALOG paimon_cat");
        tEnv.executeSql("CREATE DATABASE IF NOT EXISTS hello_db");
        tEnv.executeSql("USE hello_db");

        tEnv.executeSql(
                "CREATE TABLE IF NOT EXISTS greetings ("
                        + "  greeting_id INT,"
                        + "  message STRING,"
                        + "  event_count BIGINT,"
                        + "  last_seen TIMESTAMP(3),"
                        + "  PRIMARY KEY (greeting_id) NOT ENFORCED"
                        + ") WITH ("
                        + "  'bucket' = '2'"
                        + ")"
        );

        tEnv.executeSql(
                "CREATE TEMPORARY TABLE greeting_events ("
                        + "  greeting_id INT,"
                        + "  event_time AS CURRENT_TIMESTAMP"
                        + ") WITH ("
                        + "  'connector' = 'datagen',"
                        + "  'rows-per-second' = '5',"
                        + "  'fields.greeting_id.kind' = 'random',"
                        + "  'fields.greeting_id.min' = '1',"
                        + "  'fields.greeting_id.max' = '5'"
                        + ")"
        );

        LOG.info("Submitting streaming upsert job into paimon_cat.hello_db.greetings...");
        TableResult result = tEnv.executeSql(
                "INSERT INTO greetings "
                        + "SELECT "
                        + "  greeting_id, "
                        + "  CASE greeting_id "
                        + "    WHEN 1 THEN 'Hello, Apache Paimon!' "
                        + "    WHEN 2 THEN 'Streaming Lakehouse on Flink 1.20' "
                        + "    WHEN 3 THEN 'ACID Upserts on Minikube PVC' "
                        + "    WHEN 4 THEN 'Snapshots & Time Travel Ready' "
                        + "    ELSE 'Powered by Flink K8s Operator' "
                        + "  END AS message, "
                        + "  COUNT(*) AS event_count, "
                        + "  MAX(event_time) AS last_seen "
                        + "FROM greeting_events "
                        + "GROUP BY greeting_id"
        );
        result.await();
    }

    private static void runBatchSmokeTest(String warehouse) throws Exception {
        TableEnvironment batchEnv = TableEnvironment.create(EnvironmentSettings.inBatchMode());
        batchEnv.executeSql(
                "CREATE CATALOG paimon_cat WITH ("
                        + "  'type' = 'paimon',"
                        + "  'warehouse' = '" + warehouse + "'"
                        + ")"
        );
        batchEnv.executeSql("USE CATALOG paimon_cat");
        batchEnv.executeSql("CREATE DATABASE IF NOT EXISTS hello_db");
        batchEnv.executeSql("USE hello_db");
        batchEnv.executeSql("DROP TABLE IF EXISTS greetings");
        batchEnv.executeSql(
                "CREATE TABLE greetings ("
                        + "  greeting_id INT,"
                        + "  message STRING,"
                        + "  event_count BIGINT,"
                        + "  PRIMARY KEY (greeting_id) NOT ENFORCED"
                        + ") WITH ("
                        + "  'bucket' = '2'"
                        + ")"
        );
        batchEnv.executeSql(
                "INSERT INTO greetings VALUES "
                        + "(1, 'Hello, Apache Paimon!', 1), "
                        + "(2, 'Streaming Lakehouse on Flink 1.20', 1)"
        ).await();
        batchEnv.executeSql(
                "INSERT INTO greetings VALUES "
                        + "(1, 'Hello, Apache Paimon! (Upserted)', 2)"
        ).await();
        try (CloseableIterator<Row> it = batchEnv.executeSql("SELECT * FROM greetings ORDER BY greeting_id").collect()) {
            while (it.hasNext()) {
                System.out.println("ROW: " + it.next());
            }
        }
    }
}
