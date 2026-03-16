# Databricks notebook source
# This notebook is intentionally thin: it wires Spark + config into the pure-Python pipeline.

from data_foundry_brick.config.load import load_yaml_config
from data_foundry_brick.pipeline.bronze_to_silver import run_bronze_to_silver

# COMMAND ----------

# Choose environment (dev/prod)
dbutils.widgets.dropdown("env", "dev", ["dev", "prod"])
env = dbutils.widgets.get("env")

config = load_yaml_config(f"../configs/{env}.yml")

# SparkSession is provided by Databricks as `spark`
run_bronze_to_silver(spark, config)

