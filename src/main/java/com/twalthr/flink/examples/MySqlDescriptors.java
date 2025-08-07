package com.twalthr.flink.examples;

import org.apache.flink.table.api.DataTypes;
import org.apache.flink.table.api.Schema;
import org.apache.flink.table.api.TableDescriptor;

/**
 * Descriptors for MySQL tables.
 *
 * <p>It contains table descriptors for a CDC source and regular JDBC sinks/look-up tables.
 *
 * <p>The CDC source descriptor (`TRANSACTIONS_CDC`) uses the "reader" user which has the sufficient
 * privileges for reading the binlog.
 *
 * <p>The JDBC descriptors (`TRANSACTIONS_JDBC`, `CUSTOMERS_JDBC`) use the "inserter" user for
 * writing or looking up data.
 */
public class MySqlDescriptors {

  private static final String HOSTNAME = "localhost";
  private static final String DATABASE = "example_db";

  // ---------------------------------------------------------------------------------------------
  // CDC Descriptors
  // ---------------------------------------------------------------------------------------------

  public static final TableDescriptor TRANSACTIONS_CDC =
      forCdc("Transactions", "reader", "password")
          .schema(
              Schema.newBuilder()
                  .column("t_id", DataTypes.BIGINT().notNull())
                  .column("t_amount", DataTypes.INT().notNull())
                  .column("t_customer_id", DataTypes.BIGINT().notNull())
                  .columnByExpression("t_proctime", "PROCTIME()")
                  .primaryKey("t_id")
                  .build())
          .build();

  private static TableDescriptor.Builder forCdc(String table, String user, String password) {
    return TableDescriptor.forConnector("mysql-cdc")
        .option("hostname", HOSTNAME)
        .option("port", StartMySqlContainer.getPort())
        .option("username", user)
        .option("password", password)
        .option("database-name", DATABASE)
        .option("table-name", table)
        .option("server-id", "5800-5900") // server-id must be unique for every source
        .option("heartbeat.interval", "1s");
  }

  // ---------------------------------------------------------------------------------------------
  // JDBC Descriptors
  // ---------------------------------------------------------------------------------------------

  public static final TableDescriptor TRANSACTIONS_JDBC =
      forJdbc("Transactions", "inserter", "password")
          .schema(
              Schema.newBuilder()
                  .column("t_id", DataTypes.BIGINT().notNull())
                  .column("t_amount", DataTypes.INT().notNull())
                  .column("t_customer_id", DataTypes.BIGINT().notNull())
                  .primaryKey("t_id")
                  .build())
          .build();

  public static final TableDescriptor CUSTOMERS_JDBC =
      forJdbc("Customers", "inserter", "password")
          .schema(
              Schema.newBuilder()
                  .column("c_id", DataTypes.BIGINT().notNull())
                  .column("c_name", DataTypes.STRING().notNull())
                  .primaryKey("c_id")
                  .build())
          .build();

  private static TableDescriptor.Builder forJdbc(String table, String user, String password) {
    return TableDescriptor.forConnector("jdbc")
        .option(
            "url",
            "jdbc:mysql://"
                + HOSTNAME
                + ":"
                + StartMySqlContainer.getPort()
                + "/"
                + DATABASE)
        .option("table-name", table)
        .option("username", user)
        .option("password", password);
  }

  private MySqlDescriptors() {}
}
