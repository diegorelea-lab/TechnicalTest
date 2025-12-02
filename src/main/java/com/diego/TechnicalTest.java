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

        //=============================
        // 0. Create an auxiliar dataframe with age ranges
        //=============================

        Dataset <Row> dfAgeRange = df.withColumn("age_range", 
                        when(col("age").between(18,24), "18-24")
                        .when(col("age").between(25,35), "25-35")
                        .when(col("age").between(36,45), "36-50")
                        .otherwise("50+"));

        // ============================
        // 1. Loans by age range
        // ============================
        Dataset<Row> loansByAgeRange = (
                        dfAgeRange
                .filter(col("loan").equalTo("yes"))
                .groupBy("age_range")
                .count()
                .orderBy(desc("count"))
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
        Dataset<Row> balanceStats = (
                dfAgeRange
                .groupBy("age_range", "marital")
                .agg(
                        max("balance").alias("max_balance")
                )
                .orderBy(
                        desc("max_balance")
                )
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
        Dataset<Row> contact25to35 = (
                dfAgeRange
                .filter(col("age_range").equalTo("25-35"))
                .groupBy("contact")
                .agg(count("*").alias("count"))
                .orderBy(desc("count"))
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
        Dataset<Row> balanceCampaign = (
                dfAgeRange
                .groupBy("campaign", "marital","job")
                .agg(
                        avg("balance").alias("avg_balance"),
                        min("balance").alias("min_balance"),
                        max("balance").alias("max_balance"))   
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
        Dataset<Row> mostCommonJob = dfAgeRange
                .select("job", "marital")
                .filter("marital == 'married' AND housing == 'yes' AND campaign = 3 AND balance > 1200"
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