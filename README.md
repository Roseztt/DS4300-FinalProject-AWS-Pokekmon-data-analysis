# DS4300 | Pokémon types and base speed

How did the mix of primary types change between Generations I and II? Which common types also have high average base speed? We used PokéAPI data for 251 species to answer these questions. A generation identifies when a species debuted. Type and speed come from its default form in the API.

## How the pipeline works

A Python script on EC2 collects two JSON records per species and the AWS CLI uploads them to S3. The species record gives us the debut generation. The default Pokémon record gives us the primary type and base speed. An AWS Glue Spark job joins the records by species name and writes one row per species to S3 in Parquet format, partitioned by generation. Athena queries those files with SQL. A local Jupyter notebook reads the Athena export and draws both figures.

| File | Purpose |
| --- | --- |
| `ingest_all.py` | Collect paired records for the analysis. |
| `pokemon_glue_etl.py` | Clean and join raw JSON, check for missing or duplicate species, and write Parquet partitioned by generation. |
| `pokemon_visualizations.ipynb` | Validate the exported rows and generate the heatmap and treemap. |
| `ingest.py` | Earlier one-species test using Pikachu. The rebuild below uses `ingest_all.py`. |

## Design decisions

### Processing (`pokemon_glue_etl.py`)

- **Spark on AWS Glue.** The transformation runs as a distributed Spark job, not on a single machine. Spark splits the work across Glue workers, and more workers can be assigned as the input grows. For example, collecting all species instead of the first 251 needs no change to the code.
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
- **Early checks.** The script confirms that each record's ID matches the requested ID, that each species has exactly one default form, and that no species appears twice.

## Rebuild in a fresh AWS Academy Learner Lab

### 1. Set up S3 and EC2

1. Start the Learner Lab and open the AWS console in **US East (N. Virginia)**. Create a private S3 bucket with a globally unique name. Use that same name wherever `YOUR-BUCKET` appears below.
2. Upload `ingest_all.py` to the root of the bucket. The dataset will go in `raw/`, the Glue output in `curated/pokemon/`, and Athena query results in `athena-results/`.
3. Launch an Amazon Linux EC2 instance with the lab's **LabInstanceProfile** and internet access. For browser-based SSH, use a public subnet and public IPv4 address and allow inbound TCP port 22 from the region's EC2 Instance Connect service. Open the running instance with **Connect → EC2 Instance Connect**.

### 2. Collect the raw records on EC2

Run these commands in the EC2 terminal with Python 3 and the AWS CLI. The limit reproduces the first two generations used in the figures.

```bash
BUCKET='YOUR-BUCKET'
mkdir -p ~/pokemon-project
cd ~/pokemon-project
aws s3 cp "s3://$BUCKET/ingest_all.py" ./ingest_all.py
python3 ingest_all.py --limit 251 --raw-dir raw
aws s3 sync ./raw/ "s3://$BUCKET/raw/" --exclude "*" --include "*.json"
```

On a fresh run, the script should print `Complete: 251 species, 502 paired JSON files.` Check that S3 contains both `raw/pokemon_25.json` and `raw/species_25.json` for Pikachu. If collection is interrupted, rerun the Python command in the same directory. It reuses completed local JSON files. Run the S3 sync after collection finishes.

### 3. Transform the data with Glue

In AWS Glue Studio, create a **Spark** script job named `pokemon-clean-and-join` and select **LabRole**. Paste in `pokemon_glue_etl.py`. Change the `bucket` variable near the top of the script to your bucket name, then save and run the job.

Wait for **Succeeded** in the job's **Runs** tab. For this 251-species rebuild, the CloudWatch output should include `Curated species: 251`. The job writes Parquet files under `curated/pokemon/`, in one folder per generation (`generation=generation-i/`, `generation=generation-ii/`), and replaces that output on each successful write. Partitioning lets Athena skip the folders a query's `generation` filter excludes. The raw files stay in `raw/`.

### 4. Query the data and export the 251 rows

Open the Athena query editor, select **AwsDataCatalog**, and set the query result location to `s3://YOUR-BUCKET/athena-results/`. Run each SQL statement separately. Replace `YOUR-BUCKET` in the table location.

```sql
CREATE DATABASE IF NOT EXISTS pokemon_db;
```

If you created `pokemon_db.pokemon` before the output was partitioned, drop it first. Dropping an external table removes only its definition. The Parquet files stay in S3.

```sql
DROP TABLE IF EXISTS pokemon_db.pokemon;
```

`generation` is declared as a partition column because its values come from the folder names, not from inside the Parquet files.

```sql
CREATE EXTERNAL TABLE IF NOT EXISTS pokemon_db.pokemon (
    species_id INT,
    name STRING,
    primary_type STRING,
    base_speed INT
)
PARTITIONED BY (generation STRING)
STORED AS PARQUET
LOCATION 's3://YOUR-BUCKET/curated/pokemon/';
```

Load the partitions Glue wrote. Run this again whenever the job adds a new generation folder.

```sql
MSCK REPAIR TABLE pokemon_db.pokemon;
```

First, verify the number of distinct species in each cohort.

```sql
SELECT generation, COUNT(DISTINCT species_id) AS species_count
FROM pokemon_db.pokemon
WHERE generation IN ('generation-i', 'generation-ii')
GROUP BY generation
ORDER BY generation;
```

The expected counts are **151** for Generation I and **100** for Generation II. Next, run the query below and select **Download results CSV** on this result. The notebook needs all 251 individual rows.

```sql
SELECT species_id, name, generation, primary_type, base_speed
FROM pokemon_db.pokemon
WHERE generation IN ('generation-i', 'generation-ii')
ORDER BY species_id;
```

### 5. Generate the figures locally

Place the downloaded CSV beside `pokemon_visualizations.ipynb`. In the notebook's first code cell, set `csv_path` to the downloaded filename. From that directory, start Jupyter in a Python environment with the dependencies installed.

```bash
python3 -m pip install jupyterlab pandas matplotlib
python3 -m jupyterlab pokemon_visualizations.ipynb
```

Select **Run All Cells**. The notebook checks the five required fields, unique species IDs and cohort sizes before saving two PNGs beside the notebook.

| Output | How to read it | Result from our export |
| --- | --- | --- |
| `pokemon_type_heatmap.png` | Each cell shows the percentage of a generation's new species with a given primary type. | Poison fell from 14 of 151 species (9.3%) to 1 of 100 (1.0%), the largest decline in share. |
| `pokemon_speed_treemap.png` | Tile area shows species count. Color shows mean base speed. | Water was the most common type (46 species, mean speed 63.5). Ghost had the highest mean speed (92.5), based on four species. |

Data source: [PokéAPI v2](https://pokeapi.co/docs/v2).
