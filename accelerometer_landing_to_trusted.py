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

# Script generated for node Accelerometer Landing
AccelerometerLanding_node1797129491892 = glueContext.create_dynamic_frame.from_options(format_options={"multiLine": "false"}, connection_type="s3", format="json", connection_options={"paths": ["s3://stedi-lakehouse-dgalvez/accelerometer/landing/"], "recurse": True}, transformation_ctx="AccelerometerLanding_node1797129491892")

# Script generated for node Customer Trusted
CustomerTrusted_node1797129591862 = glueContext.create_dynamic_frame.from_catalog(database="stedi", table_name="customer_trusted", transformation_ctx="CustomerTrusted_node1797129591862")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT accel.*
FROM accel
INNER JOIN cust
  ON accel.user = cust.email
'''
SQLQuery_node1797129631782 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"accel":AccelerometerLanding_node1797129491892, "cust":CustomerTrusted_node1797129591862}, transformation_ctx = "SQLQuery_node1797129631782")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1797129631782, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1797129392998", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1797129688542 = glueContext.getSink(path="s3://stedi-lakehouse-dgalvez/accelerometer/trusted/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="AmazonS3_node1797129688542")
AmazonS3_node1797129688542.setCatalogInfo(catalogDatabase="stedi",catalogTableName="accelerometer_trusted")
AmazonS3_node1797129688542.setFormat("json")
AmazonS3_node1797129688542.writeFrame(SQLQuery_node1797129631782)
job.commit()
