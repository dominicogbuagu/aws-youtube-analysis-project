import sys

from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.transforms import ApplyMapping, DropNullFields, ResolveChoice
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

# --------------------------------------------------------------------------------------
# Glue job parameters
# --------------------------------------------------------------------------------------
# Glue always passes job args via sys.argv; we only need JOB_NAME here.
args = getResolvedOptions(sys.argv, ["JOB_NAME"])

# --------------------------------------------------------------------------------------
# Spark / Glue initialization (standard Glue boilerplate)
# --------------------------------------------------------------------------------------
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session  # kept for parity; not directly used below
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

# --------------------------------------------------------------------------------------
# Source configuration
# --------------------------------------------------------------------------------------
SOURCE_DATABASE = "db_youtube_raw"
SOURCE_TABLE = "raw_statistics"

# Only read the regions we care about (predicate pushdown to reduce data scanned)
PREDICATE_PUSHDOWN = "region in ('ca','gb','us')"

# Read from Glue Catalog as a DynamicFrame
source_dyf = glue_context.create_dynamic_frame.from_catalog(
    database=SOURCE_DATABASE,
    table_name=SOURCE_TABLE,
    transformation_ctx="datasource0",
    push_down_predicate=PREDICATE_PUSHDOWN,
)

# --------------------------------------------------------------------------------------
# Transformations
# --------------------------------------------------------------------------------------
# Explicit schema mapping (keeps behavior identical to the original)
MAPPINGS = [
    ("video_id", "string", "video_id", "string"),
    ("trending_date", "string", "trending_date", "string"),
    ("title", "string", "title", "string"),
    ("channel_title", "string", "channel_title", "string"),
    ("category_id", "long", "category_id", "long"),
    ("publish_time", "string", "publish_time", "string"),
    ("tags", "string", "tags", "string"),
    ("views", "long", "views", "long"),
    ("likes", "long", "likes", "long"),
    ("dislikes", "long", "dislikes", "long"),
    ("comment_count", "long", "comment_count", "long"),
    ("thumbnail_link", "string", "thumbnail_link", "string"),
    ("comments_disabled", "boolean", "comments_disabled", "boolean"),
    ("ratings_disabled", "boolean", "ratings_disabled", "boolean"),
    ("video_error_or_removed", "boolean", "video_error_or_removed", "boolean"),
    ("description", "string", "description", "string"),
    ("region", "string", "region", "string"),
]

mapped_dyf = ApplyMapping.apply(
    frame=source_dyf,
    mappings=MAPPINGS,
    transformation_ctx="applymapping1",
)

# Normalize "choice" types into structs where needed (same as original)
resolved_dyf = ResolveChoice.apply(
    frame=mapped_dyf,
    choice="make_struct",
    transformation_ctx="resolvechoice2",
)

# Drop null fields (same as original)
non_null_dyf = DropNullFields.apply(
    frame=resolved_dyf,
    transformation_ctx="dropnullfields3",
)

# --------------------------------------------------------------------------------------
# Sink configuration
# --------------------------------------------------------------------------------------
TARGET_S3_PATH = "s3://de-on-youtube-cleansed-useast1-dev/youtube/raw_statistics/"
PARTITION_KEYS = ["region"]

# Original logic: coalesce to a single file *before* converting back to DynamicFrame
# Note: With partitionKeys=["region"], you will effectively get one file per region partition.
single_part_df = non_null_dyf.toDF().coalesce(1)

final_dyf = DynamicFrame.fromDF(
    single_part_df,
    glue_context,
    "df_final_output",
)

# Write parquet to S3, partitioned by region (same as original output intent)
glue_context.write_dynamic_frame.from_options(
    frame=final_dyf,
    connection_type="s3",
    connection_options={
        "path": TARGET_S3_PATH,
        "partitionKeys": PARTITION_KEYS,
    },
    format="parquet",
    transformation_ctx="datasink4",
)

# --------------------------------------------------------------------------------------
# Commit job (finalize bookkeeping)
# --------------------------------------------------------------------------------------
job.commit()