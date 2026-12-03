"""Fetch Pikachu's two PokéAPI records and save them next to this script."""

import json
from pathlib import Path
from urllib.request import Request, urlopen

# PokéAPI's CDN returns 403 for the default "Python-urllib" User-Agent.
HEADERS = {"User-Agent": "pokemon-project-ingest/1.0"}


def fetch_json(url):
    with urlopen(Request(url, headers=HEADERS), timeout=30) as response:
        return json.load(response)


def main():
    pokemon = fetch_json("https://pokeapi.co/api/v2/pokemon/25/")
    species = fetch_json(pokemon["species"]["url"])

    raw = Path(__file__).resolve().parent / "raw"
    raw.mkdir(exist_ok=True)
    for dataset, record in [("pokemon", pokemon), ("species", species)]:
        path = raw / f"{dataset}_{record['id']}.json"
        with path.open("w", encoding="utf-8") as output:
            json.dump(record, output, indent=2, ensure_ascii=False)
        print(f"Saved raw/{path.name}")

    print(pokemon["name"], species["generation"]["name"])


if __name__ == "__main__":
    main()
