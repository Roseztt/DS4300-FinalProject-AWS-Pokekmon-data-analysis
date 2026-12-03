"""Download default Pokémon and species records for the DS4300 Glue job."""
import argparse
import json
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

FIRST_PAGE = "https://pokeapi.co/api/v2/pokemon-species/?limit=100"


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
            time.sleep(int(delay) if delay.isdigit() else 2 ** attempt)
        except (URLError, TimeoutError, ConnectionError):
            if attempt == 4:
                raise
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
            print(f"Target: {expected} of {page['count']} species", flush=True)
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
                print(f"Completed {len(seen)}/{expected}", flush=True)
            if limit is not None and len(seen) == expected:
                break
        if limit is not None and len(seen) == expected:
            break
        url = page["next"]
    if len(seen) != expected:
        raise ValueError(f"Expected {expected} species, processed {len(seen)}")
    print(f"Complete: {len(seen)} species, {2 * len(seen)} paired JSON files.", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, help="Process the first N species for a trial run")
    parser.add_argument("--raw-dir", type=Path, default=Path(__file__).resolve().parent / "raw")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    collect(args.raw_dir, args.limit)
