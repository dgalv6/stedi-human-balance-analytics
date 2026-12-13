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

# Script generated for node Step Trainer Landing
StepTrainerLanding_node1797131593313 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://stedi-lakehouse-dgalvez/step_trainer/landing/"], "recurse": True}, transformation_ctx="StepTrainerLanding_node1797131593313")

# Script generated for node Customer Curated
CustomerCurated_node1797131635488 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_curated", transformation_ctx="CustomerCurated_node1797131635488")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT st.*
FROM st
INNER JOIN cust
  ON st.serialnumber = cust.serialnumber
'''
SQLQuery_node1797131671530 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"st":StepTrainerLanding_node1797131593313, "cust":CustomerCurated_node1797131635488}, transformation_ctx = "SQLQuery_node1797131671530")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1797131671530, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797131446050", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1797131760963 = glueContext.getSink(path="s3://stedi-lakehouse-dgalvez/step_trainer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1797131760963")
AmazonS3_node1797131760963.setCatalogInfo(catalogDatabase="stedi",catalogTableName="step_trainer_trusted")
AmazonS3_node1797131760963.setFormat("json")
AmazonS3_node1797131760963.writeFrame(SQLQuery_node1797131671530)
job.commit()
