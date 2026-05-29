import os
import json
import pandas as pd
import numpy as np
from pathlib import Path
from astroquery.simbad import Simbad
from src.utils.io_utils import stream_chunks_to_path, generate_timestamped_path

REGEX_NORMALIZED_TITLES_PATH = "d:/Personal/astrosat-visualization-pipeline/data/interim/regex_normalized_titles.csv"
SIMBAD_FETCHED_COORDINATES_PATH = "d:/Personal/astrosat-visualization-pipeline/data/enriched/simbad_fetched_coordinates_path.csv"
SIMBAD_CATALOG_FAILURES_PATH = "d:/Personal/astrosat-visualization-pipeline/data/dlq/simbad_catalog_failures_path.csv"

CACHE_FILE_PATH = "d:/Personal/astrosat-visualization-pipeline/data/cache/simbad_cache.json"

def query_simbad_api(target_name: str) -> dict:
    payload = {
        "simbad_official_name": "NOT_FOUND",
        "simbad_ra": np.nan,
        "simbad_dec": np.nan,
        "lookup_status": "SUCCESS",
    }
    try:
        result_table = Simbad.query_object(target_name)
        if result_table is not None and len(result_table)>0:
            raw_name = result_table["main_id"][0]
            payload["simbad_official_name"] = (
                raw_name.decode("utf-8")
                if isinstance(raw_name, bytes)
                else str(raw_name)
            )
            # Extract numeric coordinate values safely
            payload["simbad_ra"] = float(result_table["ra"][0])
            payload["simbad_dec"] = float(result_table["dec"][0])
        else:
            payload["lookup_status"] = "TARGET MISSING IN CATALOG"
    except Exception as e:
        payload["lookup_status"] = f"API ERROR: {e}"
    return payload


def enrich_simbad(regex_normalized_titles: str, simbad_fetched_coordinates_path:str,simbad_catalog_failures_path:str, cache_file_path:str, chunk_size = 10):
    if not os.path.exists(regex_normalized_titles):
        raise FileNotFoundError(f"Could not find data at: {regex_normalized_titles}")
    simbad_fetched_coordinates_path = generate_timestamped_path(simbad_fetched_coordinates_path)
    simbad_catalog_failures_path = generate_timestamped_path(simbad_catalog_failures_path)
    Path(cache_file_path).parent.mkdir(parents=True, exist_ok=True)
    cache = {}
    if os.path.exists(cache_file_path):
        try:
            with open(cache_file_path, "r") as f:
                cache = json.load(f)
        except json.JSONDecodeError:
            print("Cache file corrupted or empty. Starting with fresh cache.")
    cache_hits = 0
    api_calls = 0
    for chunk in pd.read_csv(regex_normalized_titles, chunksize=chunk_size):
        simbad_data = []
        # Query clean name from simbad
        for target_name in chunk['Cleaned_Target_Name']:
            target_str = str(target_name)

            # Check if this object was already fetched in a previous pipeline execution
            if target_str in cache:
                cache_hits += 1
                # Retrieve local copy instantly without touching the internet
                simbad_data.append(cache[target_str])
            else:
                api_calls += 1
                # Cache Miss: Trigger live third-party network API call
                api_result = query_simbad_api(target_str)

                # Commit fresh data to our local in-memory registry map
                cache[target_str] = api_result
                simbad_data.append(api_result)
        simbad_df = pd.DataFrame(simbad_data)
        simbad_df.columns = [
            "_".join(word.capitalize() for word in col.split("_")) 
            for col in simbad_df.columns
        ]
        chunk = pd.concat([chunk.reset_index(drop = True),simbad_df], axis = 1)
        mandatory_columns = ['Simbad_Ra','Simbad_Dec','Simbad_Official_Name']
        stream_chunks_to_path(positive_path=simbad_fetched_coordinates_path, negative_path=simbad_catalog_failures_path,chunk=chunk,mandatory_columns=mandatory_columns)
    with open(cache_file_path, "w") as f:
        json.dump(cache, f, indent=4)
    print(f"\n Pipeline Enrichment Statistics :: Cache Hits (Skipped API): {cache_hits} :: Network API Extractions: {api_calls} :: Permanent Local Cache Updated: {CACHE_FILE_PATH}")


if __name__ == "__main__":
    enrich_simbad(REGEX_NORMALIZED_TITLES_PATH,SIMBAD_FETCHED_COORDINATES_PATH,SIMBAD_CATALOG_FAILURES_PATH,CACHE_FILE_PATH)
    print("Data has been enriched. Proceeding with Processing...")
