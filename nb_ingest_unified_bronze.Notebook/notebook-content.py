# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {}
# META }

# MARKDOWN ********************

# 0. Import and config

# CELL ********************

from pyspark.sql import functions as F
from py4j.protocol import Py4JJavaError
from datetime import datetime
import hashlib
from notebookutils import mssparkutils as msutils
import json
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Define a schema for the outcomes dataframe
outcome_schema = StructType([
    StructField("outcomekey", StringType(), True),
    StructField("filename", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("row_count", IntegerType(), True),
    StructField("schema_name", StringType(), True),
    StructField("status", StringType(), True),
    StructField("error_message", StringType(), True),
    StructField("payload_schema", StringType(), True)  # <-- New column added here
])

# OneLake ABFSS path for the Bronze table using notebook base parameters
l_str_bronze_path = f"abfss://{npb_str_workspace_id}@onelake.dfs.fabric.microsoft.com/{npb_str_lakehouse_id}/Tables/dbo/{nbp_str_bronze_table}"
l_str_outcomes_path = f"abfss://{npb_str_workspace_id}@onelake.dfs.fabric.microsoft.com/{npb_str_lakehouse_id}/Tables/dbo/{nbp_str_outcomes_table}"


'''
# notebookutils.fs operations
l_str_fld_landing = f"Files/{nbp_str_fld_landing}"
l_str_fld_ingest  = f"Files/{nbp_str_fld_ingest}"
l_str_fld_archive = f"Files/{nbp_str_fld_archive}"
l_str_fld_reject  = f"Files/{nbp_str_fld_reject}"
'''


l_str_fld_landing =  (
    f"abfss://{nbp_str_workspace}"
    f"@onelake.dfs.fabric.microsoft.com/"
    f"{nbp_str_lakehouse}.lakehouse/Files/"
    f"{nbp_str_fld_landing}"
)

l_str_fld_ingest  = (
    f"abfss://{nbp_str_workspace}"
    f"@onelake.dfs.fabric.microsoft.com/"
    f"{nbp_str_lakehouse}.lakehouse/Files/"
    f"{nbp_str_fld_ingest}"
)

l_str_fld_archive =  (
    f"abfss://{nbp_str_workspace}"
    f"@onelake.dfs.fabric.microsoft.com/"
    f"{nbp_str_lakehouse}.lakehouse/Files/"
    f"{nbp_str_fld_archive}"
)

l_str_fld_reject  =   (
    f"abfss://{nbp_str_workspace}"
    f"@onelake.dfs.fabric.microsoft.com/"
    f"{nbp_str_lakehouse}.lakehouse/Files/"
    f"{nbp_str_fld_reject}"
)
##print(l_str_fld_reject)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 1. Helper functions

# CELL ********************

def current_ts_str():
    return datetime.utcnow().strftime("%Y%m%d%H%M%S")

def make_sk(filename, ts_str):
    raw = f"{filename}|{ts_str}"
    return int(hashlib.sha256(raw.encode("utf-8")).hexdigest(), 16) % (10**9)

def make_outcome_key(filename, ts_str, kind):
    raw = f"{filename}|{ts_str}|{kind}"
    return int(hashlib.sha256(raw.encode("utf-8")).hexdigest(), 16) % (10**9)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 2. Enumerate Files

# CELL ********************

if nbp_int_test == 1:
    print("ABFSS landing path:", l_str_fld_landing )
    msutils.fs.ls(l_str_fld_landing )
    notebookutils.fs.ls(l_str_fld_landing )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if nbp_int_test == 1:
    print("ABFSS archive path:", l_str_fld_archive )
    msutils.fs.ls(l_str_fld_archive )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if nbp_int_test == 1:
    print("ABFSS archive path:", l_str_fld_reject )
    msutils.fs.ls(l_str_fld_reject )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

if nbp_int_test == 1:
    print("ABFSS archive path:", l_str_fld_ingest )
    msutils.fs.ls(l_str_fld_ingest )

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# 3. Loop through files and validate json

# CELL ********************

from datetime import datetime
import json
from pyspark.sql import functions as F

# 1. Retrieve all items from the landing folder using native notebookutils
files_list = notebookutils.fs.ls(l_str_fld_landing)

if not files_list:
    raise FileNotFoundError(f"Landing folder ingestion failed: No files discovered at '{l_str_fld_landing}'.")

if nbp_int_test == 1:
    print(type(files_list))
    print(files_list)

# 2. Iterate and process only .geojson files
for file_info in files_list:
    fname = file_info.name
    file_path = file_info.path

    if nbp_int_test == 1:
        print(f"Evaluating file: {fname} at path: {file_path}")
    
    if not fname.endswith(".geojson"):
        if nbp_int_test == 1:
            print("File skipped: extension is not .geojson")
        continue
        
    # Generate processing timestamp string
    ts_str = datetime.now().isoformat()
    row_count = None  

    try:

        '''
        # Step A: Attempt to read raw content using native file system utils
        # Fetches the file content directly as a raw string text payload
        raw_payload = notebookutils.fs.head(file_path, 1024 * 1024 * 50) # Reads up to 50MB
        
        # Strip the UTF-8 BOM if it exists, then check validity by parsing
        clean_payload = raw_payload.lstrip('\ufeff')
        json_data = json.loads(clean_payload)

        # Safely parse keys preventing KeyErrors if the structural layout changes
        features_row_count = len(json_data.get("features", []))
        metadata_row_count = json_data.get("metadata", {}).get("count", 0)

        if nbp_int_test == 1:
            print(f"Features count: {features_row_count} | Metadata count: {metadata_row_count}")

        '''

        if nbp_int_test == 1:
            print("begin reading geojson into df")

    # 1. Read the GeoJSON file using Spark's JSON parser
        df = (
            spark.read
                .option("multiline", "true")
                .option("mode", "PERMISSIVE")
                .option("columnNameOfCorruptRecord", "corrupt_log")
                .json(file_path)
        )

        if nbp_int_test == 1:
            print("geojson read into df")

        # 2. Dynamically capture the generated structural schema as a JSON string
        payload_schema = df.schema.json()

        if nbp_int_test == 1:
            print("payload schema captured")

        # 3. Check for structural corruption or truncation upfront
        is_corrupt = False
        if "corrupt_log" in df.columns:
            corruption_check = df.filter(F.col("corrupt_log").isNotNull()).count()
            if corruption_check > 0:
                is_corrupt = True
                # Raise an explicit parsing error to divert cleanly to the bad JSON catch block
                raise json.JSONDecodeError("Spark PERMISSIVE parser encountered malformed or truncated structural blocks.", "", 0)

        if not is_corrupt:
            # 4. Query metrics out of Spark struct/array fields safely
            count_metrics = df.select(
                F.coalesce(F.col("metadata.count"), F.lit(0)).alias("metadata_count"),
                F.size(F.coalesce(F.col("features"), F.array())).alias("features_count")
            ).first()

            metadata_row_count = count_metrics["metadata_count"]
            features_row_count = count_metrics["features_count"]
            
            # 5. Derive final row count metrics
            if metadata_row_count > 0: 
                row_count = metadata_row_count
            elif features_row_count > 0:
                row_count = features_row_count
            else:
                row_count = 1            

            # Generate custom lineage and primary keys
            sk = make_sk(fname, ts_str)
            outcome_key = make_outcome_key(fname, ts_str, "SUCCESS")
            
            # Construct and append valid payload row to Bronze table
            bronze_row = spark.createDataFrame(
                [(raw_payload, sk, ts_str, outcome_key)], 
                ["ingestion_column", "sk", "timestamp", "outcomekey"]
            )
            bronze_row.write.format("delta").mode("append").save(l_str_bronze_path)
            
            # Log successful completion to outcomes ledger including payload_schema
            outcome_row = spark.createDataFrame(
                [(outcome_key, fname, ts_str, row_count, nbp_str_schema, "SUCCESS", None, payload_schema)],
                schema=outcome_schema
            )
            outcome_row.write.format("delta").mode("append").option("mergeSchema", "true").save(l_str_outcomes_path)

            if nbp_int_test == 1:
                print(f"Successfully ingested: {fname}")
        
    except (json.JSONDecodeError, KeyError, TypeError) as json_err:
            # Step B: Capture bad syntax, missing attributes, or bad root structural data types
            error_message = f"JSON Structural or Parsing Error: {str(json_err)}"
            outcome_key = make_outcome_key(fname, ts_str, "MALFORMED_JSON")
            
            # Safely fallback to None if variables weren't defined before the error occurred
            err_schema = payload_schema if 'payload_schema' in locals() else None
            target_schema_name = nbp_str_schema if 'nbp_str_schema' in locals() else None

            # Write malformed exception row mapping directly to outcome_schema positions
            outcome_row = spark.createDataFrame(
                [(
                    outcome_key,          # outcomekey
                    fname,                # filename
                    ts_str,               # timestamp
                    None,                 # row_count (Int - Explicitly Null)
                    target_schema_name,   # schema_name
                    "MALFORMED_JSON",     # status
                    error_message,        # error_message
                    err_schema            # payload_schema
                )], 
                schema=outcome_schema   
            )
            outcome_row.write.format("delta").mode("append").option("mergeSchema", "true").save(l_str_outcomes_path)
            
            # Physically isolate the invalid data file out of Landing using native moving functions
            dest_reject_path = f"{l_str_fld_reject.rstrip('/')}/{fname}"
            notebookutils.fs.mv(file_path, dest_reject_path)
            print(f"Malformed JSON Isolated: {fname} moved to reject zone. Reason: {error_message}")

    except Exception as general_err:
            # Step C: Catch unexpected system environment or Delta engine writing transaction exceptions
            error_message = f"System Execution Failure: {str(general_err)}"
            outcome_key = make_outcome_key(fname, ts_str, "FAILED")
            
            # Safely fallback to None if variables weren't defined before the failure
            err_schema = payload_schema if 'payload_schema' in locals() else None
            target_schema_name = nbp_str_schema if 'nbp_str_schema' in locals() else None
            err_row_count = row_count if 'row_count' in locals() else None

            # Log catch‑all processing system exception details matching outcome_schema positions
            outcome_row = spark.createDataFrame(
                [(
                    outcome_key,          # outcomekey
                    fname,                # filename
                    ts_str,               # timestamp
                    err_row_count,        # row_count
                    target_schema_name,   # schema_name
                    "FAILED",             # status
                    error_message,        # error_message
                    err_schema            # payload_schema
                )],
                schema=outcome_schema
            )
            outcome_row.write.format("delta").mode("append").option("mergeSchema", "true").save(l_str_outcomes_path)

            print(f"System Execution Error encountered while processing {fname}: {error_message}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
