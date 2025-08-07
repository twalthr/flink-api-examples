package com.twalthr.flink.examples;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Use Flink's CDC connector ecosystem to connect to MySQL's binlog.
 *
 * <p>This example shows how to read a stream of change events and print it to the console. It does
 * not perform any further processing.
 *
 * <p>This example requires a running MySQL instance that can be started via {@link
 * StartMySqlContainer}.
 *
 * <p>{@link FillMySqlWithValues} can be executed to fill in new values and let the CDC show
 * real-time updates.
 */
public class Example_12_Table_CDC_Stream {

  static {
    // make console printing prettier
    SLF4JBridgeHandler.removeHandlersForRootLogger();
    SLF4JBridgeHandler.install();
  }

  public static void main(String[] args) {
    // setup environment
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    env.setParallelism(4);
    env.enableCheckpointing(200);
    StreamTableEnvironment tableEnv = StreamTableEnvironment.create(env);

    // register the CDC table
    tableEnv.createTable("TransactionsCDC", MySqlDescriptors.TRANSACTIONS_CDC);

    // read the CDC log and print it to the console
    tableEnv.executeSql("SELECT * FROM TransactionsCDC").print();
  }
}
