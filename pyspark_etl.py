"""
PySpark ETL Pipeline
=====================

Key Points:
- Uses PySpark DataFrame API.
- Transformation includes: remove duplicates, fill nulls, cast date, compute experience.
- Load step supports:
    * Parquet (best for big data).
    * JDBC (MySQL, PostgreSQL, Redshift, Snowflake, etc.).

Author: ETL Developer
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, when, current_date, datediff

# ------------------------
# Create Spark Session
# ------------------------
spark = SparkSession.builder     .appName("ETL_Pipeline_PySpark")     .config("spark.jars.packages", "org.postgresql:postgresql:42.2.18")     .getOrCreate()

# ------------------------
# Extract
# ------------------------
def extract_data(file_path):
    """Extract data from CSV"""
    df = spark.read.option("header", True).csv(file_path, inferSchema=True)
    print("✅ Data extracted successfully")
    return df

# ------------------------
# Transform
# ------------------------
def transform_data(df):
    """Transform data: clean & derive new columns"""
    # Drop duplicates
    df = df.dropDuplicates()

    # Fill null salary values with average salary
    avg_salary = df.select(avg(col("Salary"))).first()[0]
    df = df.withColumn("Salary", when(col("Salary").isNull(), avg_salary).otherwise(col("Salary")))

    # Convert JoiningDate to proper date
    df = df.withColumn("JoiningDate", col("JoiningDate").cast("date"))

    # Derive YearsOfExperience
    df = df.withColumn("YearsOfExperience", (datediff(current_date(), col("JoiningDate"))/365).cast("int"))

    print("✅ Data transformed successfully")
    return df

# ------------------------
# Load
# ------------------------
def load_data(df, output_path=None, jdbc_url=None, db_table=None, db_properties=None):
    """Load data into Parquet or DB"""
    if output_path:
        df.write.mode("overwrite").parquet(output_path)
        print(f"✅ Data written to Parquet at {output_path}")

    if jdbc_url and db_table and db_properties:
        df.write.jdbc(url=jdbc_url, table=db_table, mode="overwrite", properties=db_properties)
        print(f"✅ Data loaded into {db_table} via JDBC")

# ------------------------
# ETL Pipeline
# ------------------------
if __name__ == "__main__":
    # Example CSV (can replace with s3://bucket/employees.csv or wasbs:// for Azure Blob)
    input_file = "employees.csv"
    output_file = "output/employees_parquet"

    # Extract
    df = extract_data(input_file)

    # Transform
    df = transform_data(df)

    # Load Option 1: Write to Parquet
    load_data(df, output_path=output_file)

    # Load Option 2: Write to PostgreSQL (uncomment to use)
    """
    jdbc_url = "jdbc:postgresql://localhost:5432/mydb"
    db_properties = {
        "user": "db_user",
        "password": "db_pass",
        "driver": "org.postgresql.Driver"
    }
    load_data(df, jdbc_url=jdbc_url, db_table="Employees", db_properties=db_properties)
    """
