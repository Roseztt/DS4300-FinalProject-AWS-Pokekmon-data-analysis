# DS4300 | Pokémon types and base speed

Which primary types varied most in share across the nine debut generations? Which primary types had the highest proportion of fast species? Both analyses use the full set of 1,025 species. A generation identifies when a species debuted. Type and speed come from its default form in the API.

## How the pipeline works

A Python script on EC2 collects two JSON records per species and the AWS CLI uploads them to S3. The species record gives us the debut generation. The default Pokémon record gives us the primary type and base speed. An AWS Glue Spark job joins the records by species name and writes one row per species to S3 in Parquet format, partitioned by debut generation. Athena queries those files with SQL. A local Jupyter notebook reads the Athena export and draws both figures.

| File | Purpose |
| --- | --- |
| `ingest_all.py` | Collect paired records for the analysis. |
| `pokemon_glue_etl.py` | Clean and join raw JSON, check for missing or duplicate species, and write Parquet. |
| `pokemon_all_generations.ipynb` | Validate the exported rows and generate the heatmap and treemap. |

## Design decisions

### Processing (`pokemon_glue_etl.py`)

- **Spark on AWS Glue.** The transformation runs as a distributed Spark job, not on a single machine. Spark splits the work across Glue workers, and more workers can be assigned as the input grows. Going from our first 251-species run to all 1,025 species needed no change to the code.
- **Explicit read schema.** Each raw Pokémon record is about 500 KB, mostly move and sprite data we don't use. Declaring the few fields we need skips Spark's schema-inference pass over every file and keeps only those fields in memory.
- **Fail on bad input.** The reader runs in `FAILFAST` mode, so a malformed JSON file stops the job instead of silently turning into a row of nulls.
- **Cleaning rules.** The job keeps only each species' default form and takes the slot-1 type as the primary type. If alternate forms, such as regional variants, are ever added to `raw/`, they won't create extra rows per species.
- **Check before writing.** A full outer join keeps species that are missing either record. The job then requires every row to be complete and every species ID to be unique. If either check fails, it raises an error before overwriting the last good output.
- **Parquet output.** Parquet stores data by column and compresses it, so Athena reads only the columns a query uses.
- **Partitioned by generation.** The output has one folder per generation. A query that filters on generation reads only the matching folders instead of every file.

### Ingestion (`ingest_all.py`)

- **Pagination.** The script follows PokéAPI's paged species list instead of assuming a fixed ID range. `--limit` sets the size of a run.
- **Rate limits and retries.** Requests are spaced out. Temporary errors such as HTTP 429 and 503 are retried with growing waits, and the script honors the server's `Retry-After` header.
- **Resumable runs.** Files that were already downloaded are reused, so an interrupted run continues where it stopped. Each file is written to a temporary name and then renamed, so a crash never leaves a half-written JSON file.
- **Logging.** Every run writes timestamped progress, retry warnings and any fatal error to `ingest.log`, which is uploaded to `logs/` in S3. A failed run exits with an error code and says to rerun the same command to resume.
- **Early checks.** The script confirms that each record's ID matches the requested ID, that each species has exactly one default form, and that no species appears twice.

## Rebuild in a fresh AWS Academy Learner Lab

### 1. Set up S3 and EC2

1. Start the Learner Lab and open the AWS console in **US East (N. Virginia)**. Create a private S3 bucket with a globally unique name. Use that same name wherever `YOUR-BUCKET` appears below.
2. Upload `ingest_all.py` to the root of the bucket. The dataset will go in `raw/`, the Glue output in `curated/pokemon/`, ingest logs in `logs/`, and Athena query results in `athena-results/`.
3. Launch an Amazon Linux EC2 instance with the lab's **LabInstanceProfile** and internet access. For browser-based SSH, use a public subnet and public IPv4 address and allow inbound TCP port 22 from the region's EC2 Instance Connect service. Open the running instance with **Connect → EC2 Instance Connect**.

### 2. Collect the raw records on EC2

Run these commands in the EC2 terminal with Python 3 and the AWS CLI. Omit the species limit to collect the full dataset. The Athena export in step 4 includes all nine generations.

```bash
BUCKET='YOUR-BUCKET'
mkdir -p ~/pokemon-project
cd ~/pokemon-project
aws s3 cp "s3://$BUCKET/ingest_all.py" ./ingest_all.py
python3 ingest_all.py --raw-dir raw --log-file ingest.log
aws s3 sync ./raw/ "s3://$BUCKET/raw/" --exclude "*" --include "*.json"
aws s3 cp ingest.log "s3://$BUCKET/logs/ingest.log"
```

For the project dataset, the expected final message is `Complete: 1025 species, 2050 paired JSON files.` The script reads the current species count from PokéAPI, so later runs may have a different total. Check that S3 contains both `raw/pokemon_25.json` and `raw/species_25.json` for Pikachu. If collection is interrupted, rerun the Python command in the same directory. It reuses completed local JSON files. The log file keeps growing across reruns, so it records every attempt. Run the S3 sync and log upload after collection finishes.

### 3. Transform the data with Glue

In AWS Glue Studio, create a **Spark** script job named `pokemon-clean-and-join` and select **LabRole**. Paste in `pokemon_glue_etl.py`. Change the `bucket` variable near the top of the script to your bucket name. On the **Job details** tab, use these settings, then save and run the job:

- IAM role: LabRole
- Glue version: Glue 4.0
- Worker type: G.1X
- Number of workers: 2
- Job bookmarks: Disable
- Job timeout: 30 minutes

Wait for **Succeeded** in the job's **Runs** tab. For the project dataset, the CloudWatch output should include `Curated species: 1025`. The job writes Parquet files under `curated/pokemon/` and replaces that output on each successful write. The raw files stay in `raw/`.

### 4. Query the data and export all 1,025 rows

Open the Athena query editor, select **AwsDataCatalog**, and set the query result location to `s3://YOUR-BUCKET/athena-results/`. Run each SQL statement separately. Replace `YOUR-BUCKET` in the table location.

```sql
CREATE DATABASE IF NOT EXISTS pokemon_db;
```

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS pokemon_db.pokemon_by_generation (
    species_id INT,
    name STRING,
    primary_type STRING,
    base_speed INT
)
PARTITIONED BY (generation STRING)
STORED AS PARQUET
LOCATION 's3://YOUR-BUCKET/curated/pokemon/';
```

Register the generation folders and list the partitions. Run each statement separately.

```sql
MSCK REPAIR TABLE pokemon_db.pokemon_by_generation;
```

```sql
SHOW PARTITIONS pokemon_db.pokemon_by_generation;
```

For the project dataset, expect nine partitions and **1,025** distinct species across them.

```sql
SELECT COUNT(DISTINCT generation) AS generations,
       COUNT(DISTINCT species_id) AS total_species
FROM pokemon_db.pokemon_by_generation;
```

Run the query below and select **Download results CSV**. Save the result as `pokemon_data.csv`.

```sql
SELECT species_id, name, generation, primary_type, base_speed
FROM pokemon_db.pokemon_by_generation
ORDER BY species_id;
```

### 5. Generate the figures locally

Save the downloaded CSV as `Data/pokemon_data.csv`, in the `Data/` folder next to `pokemon_all_generations.ipynb`. If you use a different name or location, update `csv_path` in the notebook's first code cell. From that directory, start Jupyter in a Python environment with the dependencies installed.

```bash
python3 -m pip install jupyterlab pandas matplotlib
python3 -m jupyterlab pokemon_all_generations.ipynb
```

Select **Run All Cells**. The notebook checks the five required fields, unique species IDs, the row count, and all nine generations before saving two PNGs in the `Graphs/` folder.

| Output | How to read it |
| --- | --- |
| `Graphs/pokemon_type_heatmap_all.png` | Each cell is the share of a generation's debut species with a given primary type. Rows are ordered by the largest gap between peak and low share. |
| `Graphs/pokemon_fast_share_treemap.png` | Tile area shows the number of species in a type. Color shows the percentage within that type whose base speed reaches the dataset's 75th percentile, including ties. |

Data source: [PokéAPI v2](https://pokeapi.co/v2).
