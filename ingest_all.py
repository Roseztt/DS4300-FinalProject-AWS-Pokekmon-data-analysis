"""Download default Pokémon and species records for the DS4300 Glue job."""
import argparse
import json
import logging
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

FIRST_PAGE = "https://pokeapi.co/api/v2/pokemon-species/?limit=100"
log = logging.getLogger("ingest")


def fetch(url):
    request = Request(url, headers={"User-Agent": "DS4300-Pokemon-course-project/1.0"})
    for attempt in range(5):
        time.sleep(0.1)
        try:
            with urlopen(request, timeout=30) as response:
                return json.load(response)
        except HTTPError as exc:
            if exc.code not in (408, 429, 500, 502, 503, 504) or attempt == 4:
                raise
            delay = exc.headers.get("Retry-After", "")
            wait = int(delay) if delay.isdigit() else 2 ** attempt
            log.warning("HTTP %s from %s, retry %d/4 in %ds", exc.code, url, attempt + 1, wait)
            time.sleep(wait)
        except (URLError, TimeoutError, ConnectionError) as exc:
            if attempt == 4:
                raise
            log.warning("%s from %s, retry %d/4 in %ds", exc, url, attempt + 1, 2 ** attempt)
            time.sleep(2 ** attempt)


def read_record(directory, prefix, url):
    record_id = int(url.rstrip("/").rsplit("/", 1)[-1])
    path = directory / f"{prefix}_{record_id}.json"
    if path.exists():
        with path.open(encoding="utf-8") as source:
            record = json.load(source)
        if record["id"] != record_id:
            raise ValueError(f"Unexpected ID in {path}")
        return record

    record = fetch(url)
    if record["id"] != record_id:
        raise ValueError(f"Unexpected ID from {url}")
    temporary = path.with_suffix(".tmp")
    with temporary.open("w", encoding="utf-8") as destination:
        json.dump(record, destination, ensure_ascii=False, separators=(",", ":"))
    temporary.replace(path)
    return record


def collect(directory, limit=None):
    directory.mkdir(parents=True, exist_ok=True)
    seen = set()
    url = FIRST_PAGE
    expected = None
    while url:
        page = fetch(url)
        if expected is None:
            expected = page["count"] if limit is None else min(page["count"], limit)
            log.info("Target: %d of %d species", expected, page["count"])
        for item in page["results"]:
            species = read_record(directory, "species", item["url"])
            sid = species["id"]
            if sid in seen:
                raise ValueError(f"Duplicate species: {sid}")
            default, = [v["pokemon"] for v in species["varieties"] if v["is_default"]]
            pokemon = read_record(directory, "pokemon", default["url"])
            if not pokemon["is_default"] or pokemon["species"]["name"] != species["name"]:
                raise ValueError(f"Default form mismatch for {species['name']}")
            seen.add(sid)
            if len(seen) % 25 == 0:
                log.info("Completed %d/%d", len(seen), expected)
            if limit is not None and len(seen) == expected:
                break
        if limit is not None and len(seen) == expected:
            break
        url = page["next"]
    if len(seen) != expected:
        raise ValueError(f"Expected {expected} species, processed {len(seen)}")
    log.info("Complete: %d species, %d paired JSON files.", len(seen), 2 * len(seen))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, help="Process the first N species for a trial run")
    parser.add_argument("--raw-dir", type=Path, default=Path(__file__).resolve().parent / "raw")
    parser.add_argument("--log-file", type=Path, help="Also write the log to this file")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")

    handlers = [logging.StreamHandler()]
    if args.log_file:
        handlers.append(logging.FileHandler(args.log_file, encoding="utf-8"))
    logging.basicConfig(level=logging.INFO, handlers=handlers,
                        format="%(asctime)s %(levelname)s %(message)s")
    try:
        collect(args.raw_dir, args.limit)
    except Exception:
        log.exception("Ingest stopped. Rerun the same command to resume from saved files.")
        raise SystemExit(1)
