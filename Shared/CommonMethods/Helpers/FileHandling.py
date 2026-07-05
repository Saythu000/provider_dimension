# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

# DBTITLE 1,Cell 2
# Debug values - replace with actual values when testing
import json

payload = {
    "ClientID": "01",
    "FileID": "01",
    "FileName": "mickey.csv",
    "ClientContainer": "/tmp",
    "CurrentFolderPath": "/",
    "ProcessedFolderPath": "/tmp",
    "ColumnDelimiter": ",",
    "HasHeader": "true",
    "IgnoreHeader": "False",
    "FileLayoutID": "274",
    "FileLayoutDescription": "ProviderHierarchy",
    "SchemaFileName": "provider_hierarchy_7.12_schema.json",
    "SchemaFilePath": "/tmp",
    "TextQualifier": "\""
}
FileIds = json.dumps({"FileIds": payload})

# COMMAND ----------

from pyspark.sql import DataFrame

# lit used to add a constant value in a df
from pyspark.sql.functions import explode, col, lit
 
# StrucType - defines overall layout of the table
# StructField - defines a column
# StringType - defines a specific data inside that column
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------

def isIgnoreHeader(file: str, validation: str, delimiter: str, textQualifier: str):

    # 1. Load the JSON validation schema configuration
    fullSchema = (spark.read.format("json").option("multiline", "true").load(validation))

    # 2. Extract and clean up the FieldNames
    parsedSchema = (fullSchema.select(explode(col("columnNames"))).select(col("col.FieldName"), col("col.DataType")).filter(col("col.FieldName") != "TEMPLATE"))

    # 3. Collect the field names into a Python list
    header = [row[0].strip() for row in parsedSchema.select("FieldName").collect()]

    # 4. Build the dynamic Spark schema structure
    fields = [StructField(fieldName, StringType(), nullable=True) for fieldName in header]

    schema = StructType(fields)

    # 5. Read the target CSV file using the built schema
    dfFile1 = (
        spark.read.format("csv")
        .schema(schema)
        .option("header", False)
        .option("delimiter", delimiter)
        .option("quote", textQualifier)
        .load(file)
    )

    # 6. Drop the header row dynamically using the first column name
    first_col_name = header[0]
    dfFile = dfFile1.filter(col(first_col_name) != first_col_name)

    return dfFile

# COMMAND ----------

# # Call isIgnoreHeader instead (works with Spark Connect)
# df_result = isIgnoreHeader(
#     file=f"file:{payload['FileName']}",          
#     validation=f"file:{payload['SchemaFilePath']}", 
#     delimiter=payload["ColumnDelimiter"],
#     textQualifier=payload["TextQualifier"]
# )

# display(df_result)

# COMMAND ----------

# use when csv don't have header
def withoutHeader(file: str, validation: str, delimiter: str, textQualifier: str) -> DataFrame:

    fullSchema = spark.read.format("json").option("multiline", "true").load(validation)
    
    parsedSchema = fullSchema.select(explode(col("columnNames"))).select(col("col.FieldName"), col("col.DataType")).filter(col("col.FieldName") != "TEMPLATE")

    header = [row[0].strip() for row in parsedSchema.select("FieldName").collect()]

    fields = [StructField(fieldName, StringType(), nullable=True) for fieldName in header]

    schema = StructType(fields)

    dfFile = spark.read.format("csv").schema(schema).option("header", False).option("delimiter", delimiter).option("quote", textQualifier).load(file)

    return dfFile

# COMMAND ----------

def delimitedFile(file: str, validation: str, header: str, delimiter: str, textQualifier: str) -> DataFrame:

    df_raw = spark.read.format("csv") \
        .option("header", header) \
        .option("delimiter", delimiter) \
        .option("quote", textQualifier) \
        .load(file)

    if "TEMPLATE" in df_raw.columns:
        df_raw = df_raw.drop("TEMPLATE")

    fullSchema = spark.read.format("json").option("multiline", "true").load(validation)

    parsedSchema = fullSchema.select(explode(col("columnNames"))).select(col("col.FieldName"), col("col.DataType")).filter(col("col.FieldName") != "TEMPLATE")

    schemaHeader = [row[0].strip() for row in parsedSchema.select("FieldName").collect()]

    select_exprs = []
    for col_name in schemaHeader:
        if col_name in df_raw.columns:
            select_exprs.append(col(col_name).cast(StringType()))
        else:
            select_exprs.append(lit(None).cast(StringType()).alias(col_name))

    dfFile = df_raw.select(select_exprs)

    return dfFile

# COMMAND ----------

def path_exists(pathToCheck: str) -> bool:

    sc = spark.sparkContext
    path_class = sc._gateway.jvm.org.apache.hadoop.fs.Path
    fs_class = sc._gateway.jvm.org.apache.hadoop.fs.FileSystem

    fs = fs_class.get(sc._jsc.hadoopConfiguration())
    IsExists = fs.exists(path_class(pathToCheck))
    
    return IsExists

# COMMAND ----------

# DBTITLE 1,Cell 8
# # Call delimitedFile instead (works with Spark Connect)
# df_result = delimitedFile(
#     file=f"file:{payload['FileName']}",          
#     validation=f"file:{payload['SchemaFilePath']}", 
#     header="True",
#     delimiter=payload["ColumnDelimiter"],
#     textQualifier=payload["TextQualifier"]
# )

# display(df_result)

# COMMAND ----------

# # Call withoutHeader instead (works with Spark Connect)
# df_result = withoutHeader(
#     file=f"file:{payload['FileName']}",          
#     validation=f"file:{payload['SchemaFilePath']}", 
#     delimiter=payload["ColumnDelimiter"],
#     textQualifier=payload["TextQualifier"]
# )

# display(df_result)