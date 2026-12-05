"""AWS Glue Spark job. Read paired PokéAPI files and write one row per species."""
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

bucket = "ds4300-pokemon-527623"
raw = f"s3://{bucket}/raw"
destination = f"s3://{bucket}/curated/pokemon/"

glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
args = getResolvedOptions(sys.argv, ["JOB_NAME"])
job = Job(glue)
job.init(args["JOB_NAME"], args)

# Each object is one complete JSON response, even when formatted across many lines.
reader = spark.read.option("multiLine", "true").option("mode", "FAILFAST")
pokemon = reader.json(
    f"{raw}/pokemon_*.json",
    schema="""
        species STRUCT<name: STRING>, is_default BOOLEAN,
        types ARRAY<STRUCT<slot: INT, type: STRUCT<name: STRING>>>,
        stats ARRAY<STRUCT<base_stat: INT, stat: STRUCT<name: STRING>>>
    """,
)
species = reader.json(
    f"{raw}/species_*.json",
    schema="id INT, name STRING, generation STRUCT<name: STRING>",
)

# Select the default Pokémon form and the primary type (slot 1).
attributes = pokemon.where("is_default").selectExpr(
    "species.name AS name",
    "filter(types, t -> t.slot = 1)[0].type.name AS primary_type",
    "filter(stats, s -> s.stat.name = 'speed')[0].base_stat AS base_speed",
)
generations = species.selectExpr("id AS species_id", "name", "generation.name AS generation")
curated = generations.join(attributes, "name", "full").select(
    "species_id", "name", "generation", "primary_type", "base_speed"
).cache()

# Catch missing pairs or duplicate species before replacing this job's output.
rows = curated.count()
complete_species = curated.dropna().select("species_id").distinct().count()
if rows == 0 or rows != complete_species:
    raise ValueError(f"Found {rows} joined rows but {complete_species} unique complete species.")

# One folder per generation (generation=generation-i/, ...), so Athena reads only the
# folders a query's generation filter selects instead of scanning every file.
curated.write.mode("overwrite").partitionBy("generation").parquet(destination)
print(f"Curated species: {rows}")
curated.orderBy("species_id").show(10, truncate=False)
curated.unpersist()
job.commit()
