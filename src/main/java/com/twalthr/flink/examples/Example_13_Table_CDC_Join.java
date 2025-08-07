package com.twalthr.flink.examples;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.slf4j.bridge.SLF4JBridgeHandler;

/**
 * Use Flink's CDC connector ecosystem to connect to MySQL's binlog.
 *
 * <p>This example shows how to join a stream of change events with a regular database table using a
 * temporal join.
 *
 * <p>This example requires a running MySQL instance that can be started via {@link
 * StartMySqlContainer}.
 *
 * <p>{@link FillMySqlWithValues} can be executed to fill in new values and let the CDC show
 * real-time updates.
 */
public class Example_13_Table_CDC_Join {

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

    // --- We need a CDC source for transactions
    tableEnv.createTable("TransactionsCDC", MySqlDescriptors.TRANSACTIONS_CDC);

    // --- and a regular table source for customers
    tableEnv.createTable("CustomersJDBC", MySqlDescriptors.CUSTOMERS_JDBC);

    // join the CDC log with real-time table lookups to the Customer table
    tableEnv
        .executeSql(
            "SELECT t.t_proctime, t.t_id, c.c_name "
                + "FROM TransactionsCDC AS t "
                + "LEFT JOIN CustomersJDBC FOR SYSTEM_TIME AS OF t.t_proctime AS c "
                + "ON t.t_customer_id = c.c_id")
        .print();
  }
}
