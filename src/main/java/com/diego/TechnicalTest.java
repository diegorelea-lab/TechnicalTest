package com.diego;

import org.apache.spark.sql.*;
import static org.apache.spark.sql.functions.*;

public class TechnicalTest {

    public static void main(String[] args) {

        SparkSession spark = SparkSession.builder()
                .appName("TechnicalTest")
                .master("local[*]")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        Dataset<Row> df = spark.read()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .option("inferSchema", "true")
                .load("input/bank.csv");

        df.createOrReplaceTempView("bank");

        // ============================
        // 1. Loans by age range
        // ============================
        Dataset<Row> loansByAgeRange = spark.sql(
                "SELECT " +
                        "CASE " +
                        " WHEN age BETWEEN 18 AND 25 THEN '18-25' " +
                        " WHEN age BETWEEN 26 AND 35 THEN '26-35' " +
                        " WHEN age BETWEEN 36 AND 50 THEN '36-50' " +
                        " ELSE '50+' END AS age_range, " +
                        "COUNT(*) AS total_loans " +
                    "FROM bank " +
                    "WHERE loan = 'yes' " +
                    "GROUP BY age_range " +
                    "ORDER BY total_loans DESC"
        );

        loansByAgeRange.show();

        loansByAgeRange.write()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .mode("overwrite")
                .save("output/loans_by_age_range");


        // ============================
        // 2. Age range + marital status with highest balance
        // ============================
        Dataset<Row> balanceStats = spark.sql(
                "SELECT " +
                        "CASE " +
                        " WHEN age BETWEEN 18 AND 25 THEN '18-25' " +
                        " WHEN age BETWEEN 26 AND 35 THEN '26-35' " +
                        " WHEN age BETWEEN 36 AND 50 THEN '36-50' " +
                        " ELSE '50+' END AS age_range, " +
                        "marital, " +
                        "SUM(balance) AS total_balance " +
                    "FROM bank " +
                    "GROUP BY age_range, marital " +
                    "ORDER BY total_balance DESC"
        );

        balanceStats.show();

        balanceStats.write()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .mode("overwrite")
                .save("output/balance_by_age_marital");


        // ============================
        // 3. Most common contact method (25 - 35)
        // ============================
        Dataset<Row> contact25to35 = spark.sql(
                "SELECT contact, COUNT(*) AS total " +
                "FROM bank " +
                "WHERE age BETWEEN 25 AND 35 " +
                "GROUP BY contact " +
                "ORDER BY total DESC"
        );

        contact25to35.show();

        contact25to35.write()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .mode("overwrite")
                .save("output/contact_25_35");


        // ============================
        // 4. Avg/max/min balance by campaign + marital + job
        // ============================
        Dataset<Row> balanceCampaign = spark.sql(
                "SELECT campaign, marital, job, " +
                        "AVG(balance) AS avg_balance, " +
                        "MAX(balance) AS max_balance, " +
                        "MIN(balance) AS min_balance " +
                "FROM bank " +
                "GROUP BY campaign, marital, job " +
                "ORDER BY campaign"
        );

        balanceCampaign.show();

        balanceCampaign.write()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .mode("overwrite")
                .save("output/balance_campaign");


        // ============================
        // 5. Most common job (married + housing=yes + balance>1200 + campaign=3)
        // ============================
        Dataset<Row> mostCommonJob = spark.sql(
                "SELECT job, COUNT(*) AS total " +
                "FROM bank " +
                "WHERE marital='married' " +
                "  AND housing='yes' " +
                "  AND balance > 1200 " +
                "  AND campaign = 3 " +
                "GROUP BY job " +
                "ORDER BY total DESC"
        );

        mostCommonJob.show();

        mostCommonJob.write()
                .format("com.databricks.spark.csv")
                .option("header", "true")
                .mode("overwrite")
                .save("output/most_common_job");

        spark.stop();
    }
}