# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

import logging
from datetime import datetime
import os

# Create logs directory dynamically if it doesn't exist
try:
    notebook_dir = os.getcwd()
    project_root = os.path.abspath(os.path.join(notebook_dir, "../../.."))
except Exception:
    project_root = "/tmp"

log_dir = os.path.join(project_root, "logs")
os.makedirs(log_dir, exist_ok=True)

# Create log filename with timestamp
log_filename = os.path.join(log_dir, f"provider_hierarchy_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(log_filename),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)
logger.info("=" * 60)
logger.info("Provider Hierarchy Silver Layer Processing Started")
logger.info(f"Log file: {log_filename}")
logger.info("=" * 60)

# COMMAND ----------

try:
    dbutils.widgets.text("ClientContainer", "provider_274", "Client Container / Catalog Name")
    client_container = dbutils.widgets.get("ClientContainer").strip()
except Exception:
    client_container = "provider_274"

# Wrap catalog name in backticks for numerical safety (e.g. `274`)
safe_catalog = f"`{client_container}`"

sourcePath = f"/Volumes/{client_container}/bronze/processed_parquet/provider_hierarchy"
silverHierarchyTable = f"{safe_catalog}.silver.provider_hierarchy"
affiliationPath = f"{safe_catalog}.silver.ref_provider_affiliation"
credentialingPath = f"{safe_catalog}.silver.ref_credentialing"

print("="*60)
print("CONFIGURATION")
print("="*60)
print(f"Source Path: {sourcePath}")
print(f"Silver Hierarchy Table: {silverHierarchyTable}")
print("="*60)

logger.info("Configuration loaded:")
logger.info(f"  Source Path: {sourcePath}")
logger.info(f"  Silver Hierarchy Table: {silverHierarchyTable}")

# COMMAND ----------

def table_exists(tableToCheck):
    """Check if a table or path exists and can be read"""
    try:
        if '/' in tableToCheck:
            spark.read.format("parquet").load(tableToCheck)
        else:
            # Adding .schema forces Spark to validate table existence immediately
            spark.table(tableToCheck).schema
        logger.info(f"Data check: {tableToCheck} - Data exists")
        return True
    except Exception as e:
        logger.warning(f"Data check: {tableToCheck} - Data does not exist or is inaccessible: {str(e)}")
        return False

# COMMAND ----------

from pyspark.sql.functions import sha2, concat_ws, col, upper, trim, coalesce, lit
from pyspark.sql.types import StructType, StructField, StringType

# COMMAND ----------

# MAGIC %md
# MAGIC WITH joined_data AS (
# MAGIC         SELECT 
# MAGIC             h.CLIENT_ID, h.FILE_ID, h.LOAD_DATETIME, h.FILE_LAYOUT_ID, h.FILE_LAYOUT_DESCRIPTION,
# MAGIC             h.PROVIDERID, h.PROVIDERLASTNAME, h.PROVIDERNPI,
# MAGIC             h.LOCATIONGROUPID, h.LOCATIONRANKING, h.LOCATIONIDTYPE, h.LOCATIONID, h.LOCATIONDESC, h.LOCATIONTIN,
# MAGIC             h.LOCATIONADDRESS1, h.LOCATIONADDRESS2, h.LOCATIONCITY, h.LOCATIONSTATE, h.LOCATIONZIP,
# MAGIC             h.COUNTYCODE, h.PHONENUMBER, h.FAXNUMBER, h.CONTACTPERSON,
# MAGIC             
# MAGIC             coalesce(c.DONOTCHASE, h.DONOTCHASE, 'N') AS DONOTCHASE,
# MAGIC             coalesce(h.TIER2ID, aff.Tier2ID) AS TIER2ID,
# MAGIC             coalesce(h.TIER2DESC, aff.Tier2Description) AS TIER2DESC,
# MAGIC             coalesce(h.TIER3IDTYPE,  aff.Tier3IDType)AS TIER3IDTYPE,  
# MAGIC             coalesce(h.TIER2ADDRESS1, h.LOCATIONADDRESS1) AS TIER2ADDRESS1,
# MAGIC             coalesce(h.TIER2CITY, h.LOCATIONCITY) AS TIER2CITY,
# MAGIC             coalesce(h.TIER2STATE, h.LOCATIONSTATE) AS TIER2STATE,
# MAGIC             coalesce(h.TIER2ZIP, h.LOCATIONZIP) AS TIER2ZIP,
# MAGIC             coalesce(h.TIER3ID, aff.Tier3ID) AS TIER3ID,
# MAGIC             coalesce(h.TIER3DESC, aff.Tier3Description) AS TIER3DESC,
# MAGIC             coalesce(h.TIER3ADDRESS2, aff.Tier3Address2)    AS TIER3ADDRESS2,
# MAGIC             
# MAGIC             h.TIER2IDTYPE, h.TIER2ADDRESS2, h.TIER3IDTYPE, 
# MAGIC             coalesce(h.TIER3ADDRESS1, aff.Tier3Address1) AS TIER3ADDRESS1, 
# MAGIC             h.TIER3ADDRESS2, 
# MAGIC             coalesce(h.TIER3CITY, aff.Tier3City) AS TIER3CITY, 
# MAGIC             coalesce(h.TIER3STATE, aff.Tier3State) AS TIER3STATE, 
# MAGIC             coalesce(h.TIER3ZIP, aff.Tier3Zip) AS TIER3ZIP,
# MAGIC             h.TIER4IDTYPE, h.TIER4ID, h.TIER4DESC, h.TIER4ADDRESS1, h.TIER4ADDRESS2, h.TIER4CITY, h.TIER4STATE, h.TIER4ZIP,
# MAGIC             h.STARTDATE, h.ENDDATE
# MAGIC         FROM provider_hierarchy h
# MAGIC         LEFT JOIN ref_affiliation aff ON h.LOCATIONTIN = aff.Tier1BillingProviderTIN
# MAGIC         LEFT JOIN ref_credentialing c ON h.PROVIDERID = c.ProviderID
# MAGIC     )

# COMMAND ----------

logger.info("MAIN EXECUTION STARTED")

if table_exists(sourcePath):
    print("Loading Reference Tables...")
    if table_exists(affiliationPath):
        if '/' in affiliationPath:
            spark.read.format("parquet").load(affiliationPath).createOrReplaceTempView("ref_affiliation")
        else:
            spark.table(affiliationPath).createOrReplaceTempView("ref_affiliation")
    else:
        spark.createDataFrame([], StructType([
            StructField("Tier1BillingProviderTIN", StringType(), True),
            StructField("Tier2ID", StringType(), True),
            StructField("Tier2Description", StringType(), True),
            StructField("Tier3ID", StringType(), True),
            StructField("Tier3IDType", StringType(), True),
            StructField("Tier3Description", StringType(), True),
            StructField("Tier3Address1", StringType(), True),
            StructField("Tier3Address2", StringType(), True),
            StructField("Tier3City", StringType(), True),
            StructField("Tier3State", StringType(), True),
            StructField("Tier3Zip", StringType(), True)
        ])).createOrReplaceTempView("ref_affiliation")
        
    if table_exists(credentialingPath):
        if '/' in credentialingPath:
            spark.read.format("parquet").load(credentialingPath).createOrReplaceTempView("ref_credentialing")
        else:
            spark.table(credentialingPath).createOrReplaceTempView("ref_credentialing")
    else:
        spark.createDataFrame([], StructType([
            StructField("ProviderID", StringType(), True),
            StructField("DONOTCHASE", StringType(), True)
        ])).createOrReplaceTempView("ref_credentialing")

    print("Loading Bronze Provider Hierarchy data...")
    dfHierarchySrc = spark.read.format("parquet").load(sourcePath)
    
    # Check for any schema fields missing in source and fill them as null
    cols_to_check = [
        "DONOTCHASE", "TIER2IDTYPE", "TIER2ID", "TIER2DESC", "TIER2ADDRESS1", "TIER2ADDRESS2", "TIER2CITY", "TIER2STATE", "TIER2ZIP",
        "TIER3IDTYPE", "TIER3ID", "TIER3DESC", "TIER3ADDRESS1", "TIER3ADDRESS2", "TIER3CITY", "TIER3STATE", "TIER3ZIP",
        "TIER4IDTYPE", "TIER4ID", "TIER4DESC", "TIER4ADDRESS1", "TIER4ADDRESS2", "TIER4CITY", "TIER4STATE", "TIER4ZIP",
        "COUNTYCODE", "FAXNUMBER"
    ]
    for c in cols_to_check:
        if c not in dfHierarchySrc.columns:
            dfHierarchySrc = dfHierarchySrc.withColumn(c, lit(None).cast(StringType()))
            
    dfHierarchySrc.createOrReplaceTempView("provider_hierarchy")
    
    # SQL query for 1-to-3 record splitting and reference table enrichment
    hier_sql = """
    WITH joined_data AS (
        SELECT 
            h.CLIENT_ID, h.FILE_ID, h.LOAD_DATETIME, h.FILE_LAYOUT_ID, h.FILE_LAYOUT_DESCRIPTION,
            h.PROVIDERID, h.PROVIDERLASTNAME, h.PROVIDERNPI,
            h.LOCATIONGROUPID, h.LOCATIONRANKING, h.LOCATIONIDTYPE, h.LOCATIONID, h.LOCATIONDESC, h.LOCATIONTIN,
            h.LOCATIONADDRESS1, h.LOCATIONADDRESS2, h.LOCATIONCITY, h.LOCATIONSTATE, h.LOCATIONZIP,
            h.COUNTYCODE, h.PHONENUMBER, h.FAXNUMBER, h.CONTACTPERSON,
        
            coalesce(c.DONOTCHASE, h.DONOTCHASE, 'N') AS DONOTCHASE,
            h.TIER2IDTYPE,
            coalesce(h.TIER2ID, aff.Tier2ID) AS TIER2ID,
            coalesce(h.TIER2DESC, aff.Tier2Description) AS TIER2DESC,
            coalesce(h.TIER2ADDRESS1, h.LOCATIONADDRESS1) AS TIER2ADDRESS1,
            h.TIER2ADDRESS2,
            coalesce(h.TIER2CITY, h.LOCATIONCITY) AS TIER2CITY,
            coalesce(h.TIER2STATE, h.LOCATIONSTATE) AS TIER2STATE,
            coalesce(h.TIER2ZIP, h.LOCATIONZIP) AS TIER2ZIP,
            coalesce(h.TIER3IDTYPE, aff.Tier3IDType) AS TIER3IDTYPE,
            coalesce(h.TIER3ID, aff.Tier3ID) AS TIER3ID,
            coalesce(h.TIER3DESC, aff.Tier3Description) AS TIER3DESC,
            coalesce(h.TIER3ADDRESS1, aff.Tier3Address1) AS TIER3ADDRESS1,
            coalesce(h.TIER3ADDRESS2, aff.Tier3Address2) AS TIER3ADDRESS2,
            coalesce(h.TIER3CITY, aff.Tier3City) AS TIER3CITY,
            coalesce(h.TIER3STATE, aff.Tier3State) AS TIER3STATE,
            coalesce(h.TIER3ZIP, aff.Tier3Zip) AS TIER3ZIP,
            h.TIER4IDTYPE, h.TIER4ID, h.TIER4DESC, 
            h.TIER4ADDRESS1, h.TIER4ADDRESS2, 
            h.TIER4CITY, h.TIER4STATE, h.TIER4ZIP,
            h.STARTDATE, h.ENDDATE
        FROM provider_hierarchy h
        LEFT JOIN ref_affiliation aff ON h.LOCATIONTIN = aff.Tier1BillingProviderTIN
        LEFT JOIN ref_credentialing c  ON h.PROVIDERID = c.ProviderID
    )
    -- 1. Rendering Provider (Doctor)
    SELECT 
        CLIENT_ID, FILE_ID, LOAD_DATETIME, FILE_LAYOUT_ID, FILE_LAYOUT_DESCRIPTION,
        PROVIDERID, PROVIDERLASTNAME, PROVIDERNPI, LOCATIONGROUPID, LOCATIONRANKING,
        'rendering' AS LOCATIONIDTYPE,
        LOCATIONID, LOCATIONDESC, LOCATIONTIN,
        LOCATIONADDRESS1, LOCATIONADDRESS2, LOCATIONCITY, LOCATIONSTATE, LOCATIONZIP,
        COUNTYCODE, PHONENUMBER, FAXNUMBER, CONTACTPERSON, DONOTCHASE,
        TIER2IDTYPE, TIER2ID, TIER2DESC, TIER2ADDRESS1, TIER2ADDRESS2, TIER2CITY, TIER2STATE, TIER2ZIP,
        TIER3IDTYPE, TIER3ID, TIER3DESC, TIER3ADDRESS1, TIER3ADDRESS2, TIER3CITY, TIER3STATE, TIER3ZIP,
        TIER4IDTYPE, TIER4ID, TIER4DESC, TIER4ADDRESS1, TIER4ADDRESS2, TIER4CITY, TIER4STATE, TIER4ZIP,
        STARTDATE, ENDDATE
    FROM joined_data
    
    UNION ALL
    
    -- 2. Billing Provider (Clinic Group)
    SELECT 
        CLIENT_ID, FILE_ID, LOAD_DATETIME, FILE_LAYOUT_ID, FILE_LAYOUT_DESCRIPTION,
        LOCATIONTIN AS PROVIDERID,
        coalesce(TIER2DESC, PROVIDERLASTNAME) AS PROVIDERLASTNAME,
        TIER2ID AS PROVIDERNPI,
        LOCATIONGROUPID, LOCATIONRANKING,
        'billing' AS LOCATIONIDTYPE,
        LOCATIONTIN AS LOCATIONID,
        coalesce(TIER2DESC, PROVIDERLASTNAME) AS LOCATIONDESC,
        LOCATIONTIN,
        coalesce(TIER2ADDRESS1, LOCATIONADDRESS1) AS LOCATIONADDRESS1,
        LOCATIONADDRESS2,
        coalesce(TIER2CITY, LOCATIONCITY) AS LOCATIONCITY,
        coalesce(TIER2STATE, LOCATIONSTATE) AS LOCATIONSTATE,
        coalesce(TIER2ZIP, LOCATIONZIP) AS LOCATIONZIP,
        COUNTYCODE, PHONENUMBER, FAXNUMBER, CONTACTPERSON, DONOTCHASE,
        TIER2IDTYPE, TIER2ID, TIER2DESC, TIER2ADDRESS1, TIER2ADDRESS2, TIER2CITY, TIER2STATE, TIER2ZIP,
        TIER3IDTYPE, TIER3ID, TIER3DESC, TIER3ADDRESS1, TIER3ADDRESS2, TIER3CITY, TIER3STATE, TIER3ZIP,
        TIER4IDTYPE, TIER4ID, TIER4DESC, TIER4ADDRESS1, TIER4ADDRESS2, TIER4CITY, TIER4STATE, TIER4ZIP,
        STARTDATE, ENDDATE
    FROM joined_data
    
    UNION ALL
    
    -- 3. Rendering to Billing Link (Relationship)
    SELECT 
        CLIENT_ID, FILE_ID, LOAD_DATETIME, FILE_LAYOUT_ID, FILE_LAYOUT_DESCRIPTION,
        PROVIDERID,
        PROVIDERLASTNAME,
        PROVIDERNPI,
        LOCATIONGROUPID, LOCATIONRANKING,
        'rendering to billing' AS LOCATIONIDTYPE,
        LOCATIONTIN AS LOCATIONID,
        coalesce(TIER2DESC, PROVIDERLASTNAME) AS LOCATIONDESC,
        LOCATIONTIN,
        coalesce(TIER2ADDRESS1, LOCATIONADDRESS1) AS LOCATIONADDRESS1,
        LOCATIONADDRESS2,
        coalesce(TIER2CITY, LOCATIONCITY) AS LOCATIONCITY,
        coalesce(TIER2STATE, LOCATIONSTATE) AS LOCATIONSTATE,
        coalesce(TIER2ZIP, LOCATIONZIP) AS LOCATIONZIP,
        COUNTYCODE, PHONENUMBER, FAXNUMBER, CONTACTPERSON, DONOTCHASE,
        TIER2IDTYPE, TIER2ID, TIER2DESC, TIER2ADDRESS1, TIER2ADDRESS2, TIER2CITY, TIER2STATE, TIER2ZIP,
        TIER3IDTYPE, TIER3ID, TIER3DESC, TIER3ADDRESS1, TIER3ADDRESS2, TIER3CITY, TIER3STATE, TIER3ZIP,
        TIER4IDTYPE, TIER4ID, TIER4DESC, TIER4ADDRESS1, TIER4ADDRESS2, TIER4CITY, TIER4STATE, TIER4ZIP,
        STARTDATE, ENDDATE
    FROM joined_data
    """
    dfHierarchyJoined = spark.sql(hier_sql)
    
    print("Applying cleaning and normalization transformations...")
    # Normalise states, trim strings, handle potential nulls
    dfHierarchy = dfHierarchyJoined.distinct() \
        .withColumn("PROVIDERID", upper(trim(col("PROVIDERID")))) \
        .withColumn("PROVIDERLASTNAME", upper(trim(col("PROVIDERLASTNAME")))) \
        .withColumn("PROVIDERNPI", upper(trim(col("PROVIDERNPI")))) \
        .withColumn("LOCATIONGROUPID", upper(trim(col("LOCATIONGROUPID")))) \
        .withColumn("LOCATIONIDTYPE", upper(trim(col("LOCATIONIDTYPE")))) \
        .withColumn("LOCATIONID", upper(trim(col("LOCATIONID")))) \
        .withColumn("LOCATIONADDRESS1", upper(trim(col("LOCATIONADDRESS1")))) \
        .withColumn("LOCATIONCITY", upper(trim(col("LOCATIONCITY")))) \
        .withColumn("LOCATIONSTATE", upper(trim(col("LOCATIONSTATE")))) \
        .withColumn("LOCATIONZIP", upper(trim(col("LOCATIONZIP"))))
        
    # Generate unique HashKey for tracking changes
    dfHierarchy = dfHierarchy.withColumn(
        "HashKey", 
        sha2(concat_ws("||", *dfHierarchy.columns), 256)
    )
    
    recordCount = dfHierarchy.count()
    print(f"Found {recordCount} records to write")
    
    if recordCount > 0:
        print(f"Writing to Silver Hierarchy Table: {silverHierarchyTable}")
        spark.sql(f"DROP TABLE IF EXISTS {silverHierarchyTable}")
        dfHierarchy.write.format("delta").mode("overwrite").saveAsTable(silverHierarchyTable)
        print("Silver Provider Hierarchy table created successfully!")
    else:
        print("No records found to write.")
else:
    print("Bronze source path does not exist. Skipping execution.")
    logger.error("Source path missing")

# COMMAND ----------

# 1. Print the exact code of the 'table_exists' function currently in memory
import inspect
print("--- 'table_exists' function in memory ---")
print(inspect.getsource(table_exists))

# 2. Check if the table actually exists in the silver schema
print("\n--- Tables currently in provider_274.silver ---")
try:
    display(spark.sql("SHOW TABLES IN provider_274.silver"))
except Exception as e:
    print(f"Error checking tables: {e}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM provider_274.silver.provider_hierarchy