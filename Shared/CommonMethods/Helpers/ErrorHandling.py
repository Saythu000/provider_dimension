# Databricks notebook source
from pyspark.sql import DataFrame

# COMMAND ----------

# COMMAND ----------

def output_validation_error(df_error: DataFrame, error_path: str) -> None:
    """
    Writes validation error records natively into a high-performance distributed Delta Lake format.
    Eliminates file serialization locks and guarantees transactional cluster scaling safety.
    """
    df_error.write.format("delta").mode("append").save(error_path)

def cosolidate_error(df_error: DataFrame, error_path: str) -> None:
    # Preserved original function name string for system backwards compatibility
    output_validation_error(df_error, error_path)