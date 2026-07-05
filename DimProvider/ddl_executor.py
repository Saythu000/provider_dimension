# Databricks notebook source
dbutils.widgets.removeAll()

# COMMAND ----------

import os
import glob
import sys

# Define widgets for dynamic ClientContainer selection
try:
    dbutils.widgets.text("ClientContainer", "provider_274", "Client Container / Catalog Name")
    client_container = dbutils.widgets.get("ClientContainer").strip()
except Exception:
    client_container = "provider_274"

def execute_ddl_scripts(ddl_directory: str, client_container: str):
    sql_files = sorted(glob.glob(os.path.join(ddl_directory, "*.sql")))
    
    if not sql_files:
        print(f"No .sql files found in: {ddl_directory}")
        return

    print(f"Processing {len(sql_files)} SQL file(s) from {ddl_directory}...")
    
    failed_files = []

    for sql_file in sql_files:
        file_name = os.path.basename(sql_file)
        
        try:
            with open(sql_file, 'r', encoding='utf-8') as f:
                sql_content = f.read()
            
            # Replace catalog placeholders with backticks for numerical safety (e.g. `274`)
            sql_content = sql_content.replace("new.silver.", f"`{client_container}`.silver.")
            sql_content = sql_content.replace("new.gold.", f"`{client_container}`.gold.")
            
            # Execute statement in Spark
            spark.sql(sql_content)
            print(f"SUCCESS: {file_name}")
            
        except Exception as e:
            print(f"FAILED: {file_name} | Error: {str(e)}")
            failed_files.append((file_name, str(e)))

    # Final summary check
    if failed_files:
        print(f"\nExecution finished with {len(failed_files)} failure(s):")
        for file, error in failed_files:
            print(f"  - {file}: {error[:100]}")
        raise RuntimeError("DDL batch execution failed.")
    
    print("All DDL scripts executed successfully.")

# COMMAND ----------

if __name__ == "__main__":
    # Resolve DDL directory dynamically relative to current notebook workspace location
    import os
    current_dir = os.getcwd()
    DDL_DIR = os.path.abspath(os.path.join(current_dir, "..", "DDL", "DimProvider"))
    execute_ddl_scripts(DDL_DIR, client_container)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS provider_274.gold.dimprovider;