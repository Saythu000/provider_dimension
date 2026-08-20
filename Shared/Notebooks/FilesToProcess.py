# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

import os
import json

notebook_dir = os.getcwd()
project_root = "/Workspace/Users/saythu000@gmail.com/provider"

# Hardcoded test payloads pointing to both our generated CSV files
payload_274 = {
    "ClientID": "SENDERID",
    "FileID": "000000123",
    "FileName": "provider_hierarchy_nonsolo.csv",
    "ClientContainer": f"{project_root}/temp/274",
    "CurrentFolderPath": "",
    "ProcessedFolderPath": "/Volumes/provider_274/bronze/processed_parquet/provider_hierarchy",
    "ColumnDelimiter": ",",
    "HasHeader": "true",
    "IgnoreHeader": "False",
    "FileLayoutID": "274",
    "FileLayoutDescription": "Standard274",
    "SchemaFileName": "provider_hierarchy_7.12_schema.json",
    "SchemaFilePath": f"{project_root}/DimProvider/Bronze/Schema",
    "TextQualifier": "\""
}

payload_837 = {
    "ClientID": "SUBMITTER12345",
    "FileID": "100000001",
    "FileName": "provider1.csv",
    "ClientContainer": f"{project_root}/temp/837",
    "CurrentFolderPath": "",
    "ProcessedFolderPath": "/Volumes/provider_274/bronze/processed_parquet/provider",
    "ColumnDelimiter": ",",
    "HasHeader": "true",
    "IgnoreHeader": "False",
    "FileLayoutID": "837",
    "FileLayoutDescription": "Standard837",
    "SchemaFileName": "provider_7.12_schema.json",
    "SchemaFilePath": f"{project_root}/DimProvider/Bronze/Schema",
    "TextQualifier": "\""
}

# Ensure both payloads are wrapped inside the "FileIds" array
ProcessedJSON = json.dumps({"FileIds": [payload_274, payload_837]})

# COMMAND ----------

# DBTITLE 1,Get File List JSON For Processing
# Create widget for ProcessedJSON parameter
dbutils.widgets.text("ProcessedJSON", "", "")
widget_value = dbutils.widgets.get("ProcessedJSON")

if widget_value:
    ProcessedJSON = widget_value

# COMMAND ----------

# DBTITLE 1,Notebook Variable Assignment
# Define notebook paths using relative reference
procNotebook = "./MoveFileToProcess"

# COMMAND ----------

# DBTITLE 1,Import Libraries
from pyspark.sql.functions import explode, col
import json

# COMMAND ----------

# MAGIC %run "./MoveFileToProcess"

# COMMAND ----------

# DBTITLE 1,Call SynJSONCreatorClass
# MAGIC %run "../CommonMethods/Helpers/SynJSONCreatorClass"

# COMMAND ----------

# DBTITLE 1,Call FileHandling Notebook For Helper Methods
# MAGIC %run "../CommonMethods/Helpers/FileHandling"

# COMMAND ----------

# DBTITLE 1,Explode List Into Dataframe with Multiple Columns
if isinstance(ProcessedJSON, str):
    if not ProcessedJSON or ProcessedJSON.strip() == "":
        raise ValueError("ProcessedJSON parameter is required")
    ProcessedJSON = json.loads(ProcessedJSON)
elif not ProcessedJSON:
    raise ValueError("ProcessedJSON parameter is required")

filesDF = spark.createDataFrame([ProcessedJSON])
filesDF.show(truncate=False)
explodedFileIDs = filesDF.select(explode(col("FileIds"))).select(
    col("col.ClientID"),
    col("col.FileID"),
    col("col.FileName"),
    col("col.ClientContainer"),
    col("col.CurrentFolderPath"),
    col("col.ProcessedFolderPath"),
    col("col.ColumnDelimiter"),
    col("col.HasHeader"),
    col("col.IgnoreHeader"),
    col("col.FileLayoutID"),
    col("col.FileLayoutDescription"),
    col("col.SchemaFileName"),
    col("col.SchemaFilePath"),
    col("col.TextQualifier")
)

ErrorMessage = ""
doubleQuote = '"'

ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
try:
    currentJobId = ctx.tags().get("jobId").getOrElse(lambda: "Undefined")
except Exception:
    currentJobId = "Undefined"

rJSON = synJSONCreator()
rJSON.addBracketStart()

if explodedFileIDs.count() == 0:
    raise ValueError("No records found in explodedFileIDs. Please check the upstream payload execution.")

for row_obj in explodedFileIDs.collect():
    row = row_obj.asDict()
    
    print(f"\nBegin Processing: {row['FileID']}-{row['FileName']}")
    
    CurrPath = f"{row['ClientContainer']}{row['CurrentFolderPath']}"
    ProcessedPath = row['ProcessedFolderPath']
    SchemaFile = f"{row['SchemaFilePath']}/{row['SchemaFileName']}"
    FullFileName = f"{row['ClientContainer']}{row['CurrentFolderPath']}/{row['FileName']}"
    
    print(f"--> Target Data Path: file:{FullFileName}")
    print(f"--> Target Schema Path: file:{SchemaFile}")
    print(f"--> Target Output Path: {ProcessedPath}")
    
    # Validate Data File Presence
    try:
        check_path = FullFileName if FullFileName.startswith('/Volumes/') or FullFileName.startswith('dbfs:') else f"file:{FullFileName}"
        dbutils.fs.ls(check_path)
        is_data_file_valid = True
    except Exception as e:
        print(f"Data file check failed: {str(e)}")
        is_data_file_valid = False
    
    # Validate Schema File Presence
    try:
        check_schema = SchemaFile if SchemaFile.startswith('/Workspace/') or SchemaFile.startswith('dbfs:') else f"file:{SchemaFile}"
        dbutils.fs.ls(check_schema)
        is_schema_file_valid = True
    except Exception as e:
        print(f"Schema file check failed: {str(e)}")
        is_schema_file_valid = False
    
    # Execute Single Mapping Event
    if is_data_file_valid and is_schema_file_valid:
        rJSON.addBraceStart()
        rJSON.addNewEntry("FileID", row['FileID'])
        rJSON.addNewEntry("FileName", row['FileName'])
        
        try:
            results = process_move_file(
                ClientId=row['ClientID'],
                FileId=row['FileID'],
                FileLayoutId=row['FileLayoutID'],
                FileLayoutDescription=row['FileLayoutDescription'],
                ColumnDelimiter=row['ColumnDelimiter'],
                HasHeader=row['HasHeader'],
                IgnoreHeader=row['IgnoreHeader'],
                textQualifier=row['TextQualifier'],
                FullFileName=FullFileName,
                SchemaFile=SchemaFile,
                ProcessedPath=ProcessedPath
            )
    
            returnedJson = spark.createDataFrame([json.loads(str(results))])
    
            for x in returnedJson.collect():
                rJSON.addNewEntry("FullFilePath", ProcessedPath)
                rJSON.addNewEntry("CurrentJobId", x['CurrentJobId'])
                rJSON.addNewEntry("Status", x['Status']) 
                rJSON.addNewEntry("RecordCount", x['ProcessedCount'])     
                rJSON.addNewEntry("ErrorMessage", x['ErrorMessage'], False)                                    
                
        except Exception as e:
            clean_err = str(e).strip().replace(doubleQuote, "")
            rJSON.addNewEntry("CurrentJobId", "Undefined")
            rJSON.addNewEntry("Status", "FAILURE")
            rJSON.addNewEntry("RecordCount", "")   
            rJSON.addNewEntry("ErrorMessage", clean_err, False)   
    
        rJSON.addBraceEnd()
    
    elif not is_data_file_valid:
        rJSON.addBraceStart()
        rJSON.addNewEntry("CurrentJobId", "Undefined")
        rJSON.addNewEntry("FileID", row['FileID'])
        rJSON.addNewEntry("FileName", row['FileName'])
        rJSON.addNewEntry("FullFilePath", CurrPath)
        rJSON.addNewEntry("Status", "FAILED")
        rJSON.addNewEntry("RecordCount", "")   
        rJSON.addNewEntry("ErrorMessage", "Data File Not Found", False)
        rJSON.addBraceEnd()
        
    elif not is_schema_file_valid:
        rJSON.addBraceStart()
        rJSON.addNewEntry("CurrentJobId", "Undefined")
        rJSON.addNewEntry("FileID", row['FileID'])
        rJSON.addNewEntry("FileName", row['SchemaFileName'])
        rJSON.addNewEntry("FullFilePath", CurrPath)
        rJSON.addNewEntry("Status", "FAILED")
        rJSON.addNewEntry("RecordCount", "")   
        rJSON.addNewEntry("ErrorMessage", "Schema File Not Found", False)
        rJSON.addBraceEnd()

rJSON.addBracketEnd()

returnVal = rJSON.getJSON()
print(returnVal)

dbutils.notebook.exit(returnVal)
