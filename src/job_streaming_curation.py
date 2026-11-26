import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
from awsglue import DynamicFrame
import re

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

# Script generated for node Source_Session
Source_Session_node1793652085788 = glueContext.create_dynamic_frame.from_catalog(database="db_streaming_catalog", table_name="session", transformation_ctx="Source_Session_node1793652085788")

# Script generated for node Source_Catalog
Source_Catalog_node1793653717395 = glueContext.create_dynamic_frame.from_catalog(database="db_streaming_catalog", table_name="catalog", transformation_ctx="Source_Catalog_node1793653717395")

# Script generated for node Source_Links
Source_Links_node1795650571021 = glueContext.create_dynamic_frame.from_catalog(database="db_streaming_catalog", table_name="links", transformation_ctx="Source_Links_node1795650571021")

# Script generated for node Source_Tags
Source_Tags_node1795650573905 = glueContext.create_dynamic_frame.from_catalog(database="db_streaming_catalog", table_name="tags", transformation_ctx="Source_Tags_node1795650573905")

# Script generated for node Join Catalog + Session
JoinCatalogSession_node1793652355953 = Join.apply(frame1=Source_Catalog_node1793653717395, frame2=Source_Session_node1793652085788, keys1=["title_id"], keys2=["title_id"], transformation_ctx="JoinCatalogSession_node1793652355953")

# Script generated for node Change Schema Link
ChangeSchemaLink_node1795652879492 = ApplyMapping.apply(frame=Source_Links_node1795650571021, mappings=[("title_id", "long", "links_title_id", "long"), ("imdb_id", "long", "imdb_id", "long"), ("tmdb_id", "long", "tmdb_id", "long")], transformation_ctx="ChangeSchemaLink_node1795652879492")

# Script generated for node Join Catalog + Tag
Source_Tags_node1795650573905DF = Source_Tags_node1795650573905.toDF()
Source_Catalog_node1793653717395DF = Source_Catalog_node1793653717395.toDF()
JoinCatalogTag_node1795651705308 = DynamicFrame.fromDF(Source_Tags_node1795650573905DF.join(Source_Catalog_node1793653717395DF, (Source_Tags_node1795650573905DF['title_id'] == Source_Catalog_node1793653717395DF['title_id']), "left"), glueContext, "JoinCatalogTag_node1795651705308")

# Script generated for node Join Catalog + Session + Links
JoinCatalogSession_node1793652355953DF = JoinCatalogSession_node1793652355953.toDF()
ChangeSchemaLink_node1795652879492DF = ChangeSchemaLink_node1795652879492.toDF()
JoinCatalogSessionLinks_node1795650583049 = DynamicFrame.fromDF(JoinCatalogSession_node1793652355953DF.join(ChangeSchemaLink_node1795652879492DF, (JoinCatalogSession_node1793652355953DF['title_id'] == ChangeSchemaLink_node1795652879492DF['links_title_id']), "left"), glueContext, "JoinCatalogSessionLinks_node1795650583049")

# Script generated for node Change Schema Tag
ChangeSchemaTag_node1795652568966 = ApplyMapping.apply(frame=JoinCatalogTag_node1795651705308, mappings=[("tag_id", "string", "tag_id", "string"), ("user_id", "string", "user_id", "string"), ("title_id", "long", "title_id", "int"), ("tag", "string", "tag", "string"), ("event_timestamp", "string", "tag_timestamp", "timestamp"), ("title", "string", "title", "string"), ("release_year", "int", "release_year", "int"), ("genres", "array", "genres", "array")], transformation_ctx="ChangeSchemaTag_node1795652568966")

# Script generated for node Change Schema Catalog
ChangeSchemaCatalog_node1793653833090 = ApplyMapping.apply(frame=JoinCatalogSessionLinks_node1795650583049, mappings=[("title_id", "int", "title_id", "int"), ("title", "string", "title", "string"), ("release_year", "int", "release_year", "int"), ("genres", "array", "genres", "array"), ("session_id", "string", "session_id", "string"), ("user_id", "string", "user_id", "string"), ("rating", "double", "rating", "double"), ("event_timestamp", "string", "session_timestamp", "timestamp"), ("imdb_id", "long", "imdb_id", "long"), ("tmdb_id", "long", "tmdb_id", "long")], transformation_ctx="ChangeSchemaCatalog_node1793653833090")

# Script generated for node SQL Query
SqlQuery1 = '''
SELECT DISTINCT
  *,
  DATE_FORMAT(tag_timestamp, 'yyyy') AS year,
  DATE_FORMAT(tag_timestamp, 'MM') AS month,
  DATE_FORMAT(tag_timestamp, 'dd') AS day
FROM myDataSource
WHERE tag IS NOT NULL AND LENGTH(TRIM(tag)) > 0
'''
SQLQuery_node1795652668316 = sparkSqlQuery(glueContext, query = SqlQuery1, mapping = {"myDataSource":ChangeSchemaTag_node1795652568966}, transformation_ctx = "SQLQuery_node1795652668316")

# Script generated for node Filter
Filter_node1793655131270 = Filter.apply(frame=ChangeSchemaCatalog_node1793653833090, f=lambda row: (row["rating"] >= 1), transformation_ctx="Filter_node1793655131270")

# Script generated for node SQL Query
SqlQuery0 = '''
SELECT DISTINCT
  *,
  DATE_FORMAT(session_timestamp, 'yyyy') AS year,
  DATE_FORMAT(session_timestamp, 'MM') AS month,
  DATE_FORMAT(session_timestamp, 'dd') AS day
FROM myDataSource
'''
SQLQuery_node1795652009269 = sparkSqlQuery(glueContext, query = SqlQuery0, mapping = {"myDataSource":Filter_node1793655131270}, transformation_ctx = "SQLQuery_node1795652009269")

# Script generated for node Amazon S3
EvaluateDataQuality().process_rows(frame=SQLQuery_node1795652668316, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1795650562388", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
AmazonS3_node1795652696049 = glueContext.write_dynamic_frame.from_options(frame=SQLQuery_node1795652668316, connection_type="s3", format="glueparquet", connection_options={"path": "s3://streaming-s3-silver/curated_tags/", "partitionKeys": ["year", "month", "day"]}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1795652696049")

# Script generated for node Amazon S3
if (SQLQuery_node1795652009269.count() >= 1):
   SQLQuery_node1795652009269 = SQLQuery_node1795652009269.coalesce(1)
AmazonS3_node1793654612562 = glueContext.write_dynamic_frame.from_options(frame=SQLQuery_node1795652009269, connection_type="s3", format="glueparquet", connection_options={"path": "s3://streaming-s3-silver/curated_sessions/", "partitionKeys": ["year", "month", "day"]}, format_options={"compression": "snappy"}, transformation_ctx="AmazonS3_node1793654612562")

job.commit()