# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC ## Delta Table

# COMMAND ----------

# DBTITLE 1,Creating a delta table
data = [(1, "Alice", "Engineering", 85000),
        (2, "Bob", "Sales", 75000),
        (3, "Charlie", "Engineering", 90000)]
columns = ["id", "name", "department", "salary"]

df = spark.createDataFrame(data, columns)

df.write.format("delta").mode("overwrite").saveAsTable("employees")

print(f"Created table employees with {df.count()} records")

# COMMAND ----------

emp_df = spark.table("employees")
emp_df.show()
print(f"Total records currently in the table: {emp_df.count()}")

# COMMAND ----------

from delta.tables import DeltaTable

#To unlock Delta-specific operations
delta_tbl = DeltaTable.forName(spark, "employees")

#Show the history of the table
print("Table history:")
delta_tbl.history().show(truncate = False)

#Detail of the table
print("Table detail:")
delta_tbl.detail().show(truncate = False)

# COMMAND ----------

# DBTITLE 1,ACID Transactions
from delta.tables import DeltaTable
from pyspark.sql.functions import col

delta_tbl = DeltaTable.forName(spark, "employees")

rows_before_update = spark.table("employees").filter(col("department") == "Engineering").count()
print(f"Records matching Engineering before update: {rows_before_update}")

#Update
delta_tbl.update(
    condition = col("department") == "Engineering",
    set = {"salary": col("salary")*1.1}
)

print(f"Update complete.")
print(f"Total records in table after update: {delta_tbl.toDF().count()}")

# COMMAND ----------

#Delete
delta_tbl.delete(condition = col("name") == "Bob")

rows_after_delete = delta_tbl.toDF().count()
print(f"Records after delete: {rows_after_delete}")

# COMMAND ----------

#Merge
new_data = [(4, "David", "Sales", 80000),
            (5, "Eve", "Engineering", 95000)]
 
source_df = spark.createDataFrame(new_data, ["id", "name", "department", "salary"])
print(f"Source records to merge: {source_df.count()}")
 
delta_tbl.alias("target").merge(
       source_df.alias("source"),
       "target.id = source.id"
   ).whenMatchedUpdate(set = {
       "name": "source.name",
       "department": "source.department",
       "salary": "source.salary"
   }).whenNotMatchedInsert(values = {
       "id": "source.id",
       "name": "source.name",
       "department": "source.department",
       "salary": "source.salary"
   }).execute()
 
rows_after_merge = delta_tbl.toDF().count()

print(f"Records after merge: {rows_after_merge}")
 
delta_tbl.toDF().show()

# COMMAND ----------

print("Version history after all operations:")
delta_tbl.history().select("version", "timestamp", "operation").show(truncate=False)

# COMMAND ----------

# Querying an older version by version number
df_v0 = spark.read.format("delta").option("versionAsOf", 0).table("employees")
df_v0.show()

# Or by timestamp
df_ts = spark.read.format("delta").option("timestampAsOf", "2026-07-10 15:58:12").table("employees")
df_ts.show()

# Restoring the table to an old version (undo everything after)
delta_tbl.restoreToVersion(1)

# COMMAND ----------

# DBTITLE 1,Schema Enforcement vs Schema Evolution
# Schema Enforcement blocking a mismatched column

data2 = [(5, "Eve", "Marketing", 60000, "extra_column_value")]
data2_df = spark.createDataFrame(data2, ["id", "name", "dept", "salary", "bonus"])
print(f"New batch has {data2_df.count()} record(s) with an extra 'bonus' column not in the target schema")

try:
    data2_df.write.format("delta").mode("append").saveAsTable("employees")
    print("Append succeeded (unexpected — schema enforcement should normally block this)")
except Exception as e:
    print("Schema enforcement blocked the write, as expected.")
    print(f"Error: {e}")

# COMMAND ----------

data2_df.write.format("delta").mode("append") \
    .option("mergeSchema", "true") \
    .saveAsTable("employees")

spark.table("employees").printSchema()  

# COMMAND ----------

# DBTITLE 1,Delta Engine Platform Features
#Compacts small files into larger ones
print("Running OPTIMIZE on 'employees' table")
optimize_result = spark.sql('OPTIMIZE employees')
print("OPTIMIZE complete.")


# COMMAND ----------

# DBTITLE 1,Z-order
#Z-Ordering: co-locates data so filters on "department" are much faster
print("Running OPTIMIZE with ZORDER BY (department)")
spark.sql("OPTIMIZE employees ZORDER by (department)")
print("Z-Order optimization complete.")

# COMMAND ----------

# Data skipping in action — checking the query plan
df_filtered = spark.table("employees").filter(col("dept") == "Engineering")
print(f"Records matching dept == 'Engineering': {df_filtered.count()}")
df_filtered.explain(True)  

# COMMAND ----------

#Removes old, unrefernced  files

print("Running VACUUM with 168 hour retention.")
delta_tbl.vacuum(168)
print("VACUUM complete. Old, unreferenced files older than 168 hours have been removed.")
print(f"Final record count in 'employees': {delta_tbl.toDF().count()}")
