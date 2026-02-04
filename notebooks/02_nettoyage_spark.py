import os
import sys
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

os.environ['HADOOP_HOME'] = "C:\\hadoop"
os.environ['PATH'] = os.environ['PATH'] + ";" + "C:\\hadoop\\bin"

def main():
    spark = SparkSession.builder \
        .appName("nettoyage_spark") \
        .config("spark.hadoop.fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    try:
        df_raw = spark.read.csv("data/consommations_raw.csv", header=True)
        count_in = df_raw.count()

        df_clean = df_raw.withColumn("conso_val", 
            F.regexp_replace(F.col("consommation"), ",", ".").cast("double"))

        # Parsing des dates multi-formats
        formats = ["yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss", "dd/MM/yyyy HH:mm:ss", "dd/MM/yyyy HH:mm"]
        ts_col = F.to_timestamp(F.trim(F.col("timestamp")), formats[0])
        for fmt in formats[1:]:
            ts_col = F.when(ts_col.isNull(), F.to_timestamp(F.trim(F.col("timestamp")), fmt)).otherwise(ts_col)

        # Filtrage et dédoublonnage
        df_final = df_clean.withColumn("timestamp", F.date_trunc("hour", ts_col)) \
            .filter((F.col("timestamp").isNotNull()) & (F.col("conso_val") > 0) & (F.col("conso_val") <= 10000)) \
            .dropDuplicates(["batiment_id", "timestamp", "type_energie"])

        # Export partitionné
        df_final.withColumn("date_p", F.to_date(F.col("timestamp"))) \
            .write.mode("overwrite") \
            .partitionBy("date_p", "type_energie") \
            .parquet("output/consommations_clean")

        count_out = df_final.count()
        print(f"Lignes lues: {count_in} | Lignes propres: {count_out} | Ratio: {round((count_out/count_in)*100, 2)}%")

    except Exception as e:
        print(f"Erreur: {e}")
        sys.exit(1)
    finally:
        spark.stop()

if __name__ == "__main__":
    main()