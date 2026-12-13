import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue import DynamicFrame

def sparkSqlQuery(glueContext, query, mapping, transformation_ctx) -> DynamicFrame:
    for alias, frame in mapping.items():
        frame.toDF().createOrReplaceTempView(alias)
    result = spark.sql(query)
    return DynamicFrame.fromDF(result, glueContext, transformation_ctx)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Step Trainer Trusted
StepTrainerTrusted_node1797132417201 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="step_trainer_trusted", transformation_ctx="StepTrainerTrusted_node1797132417201")

# Script generated for node Accelerometer Trusted
AccelerometerTrusted_node1797132455577 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="accelerometer_trusted", transformation_ctx="AccelerometerTrusted_node1797132455577")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT
  st.sensorreadingtime,
  st.serialnumber,
  st.distancefromobject,
  accel.x,
  accel.y,
  accel.z
FROM st
INNER JOIN accel
  ON st.sensorreadingtime = accel.timestamp
'''
SQLQuery_node1797132519217 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"st":StepTrainerTrusted_node1797132417201, "accel":AccelerometerTrusted_node1797132455577}, transformation_ctx = "SQLQuery_node1797132519217")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1797132519217, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797132195922", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1797132569336 = glueContext.getSink(path="s3://stedi-lakehouse-dgalvez/machine_learning/curated/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1797132569336")
AmazonS3_node1797132569336.setCatalogInfo(catalogDatabase="stedi",catalogTableName="machine_learning_curated")
AmazonS3_node1797132569336.setFormat("json")
AmazonS3_node1797132569336.writeFrame(SQLQuery_node1797132519217)
job.commit()
