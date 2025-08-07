package com.twalthr.flink.examples;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.flink.types.RowKind;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Use Flink's CDC connector ecosystem to connect to MySQL's binlog.
 *
 * <p>This example shows how to convert a changelog from the Table API into a {@link DataStream} for
 * more complex event processing. The program filters for all `INSERT` and `UPDATE_AFTER` changes,
 * i.e. it ignores deletion events.
 *
 * <p>This example requires a running MySQL instance that can be started via {@link
 * StartMySqlContainer}.
 *
 * <p>{@link FillMySqlWithValues} can be executed to fill in new values and let the CDC show
 * real-time updates.
 */
public class Example_14_DataStream_CDC_Processing {

  static {
    // make console printing prettier
    SLF4JBridgeHandler.removeHandlersForRootLogger();
    SLF4JBridgeHandler.install();
  }

  public static void main(String[] args) throws Exception {
    // setup environment
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(1);
    env.enableCheckpointing(200);
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

    // register the CDC table
    tableEnv.createTable("TransactionsCDC", MySqlDescriptors.TRANSACTIONS_CDC);

    // switch to DataStream API for complex CDC processing
    DataStream<Row> cdcStream = tableEnv.toChangelogStream(tableEnv.from("TransactionsCDC"));

    // a real-life application would do something more sophisticated here
    cdcStream
        .filter(r -> r.getKind() != RowKind.DELETE)
        .executeAndCollect()
        .forEachRemaining(System.out::println);
  }
}
