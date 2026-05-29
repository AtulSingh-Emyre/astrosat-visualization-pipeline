import os
import re
import pandas as pd
from pathlib import Path
from src.utils.io_utils import stream_chunks_to_path, generate_timestamped_path

RAW_DATA_PATH = "d:/Personal/astrosat-visualization-pipeline/data/raw/raw_data.csv"
STRUCTURED_NO_NANS_PATH = "d:/Personal/astrosat-visualization-pipeline/data/staged/structured_no_nans.csv"
MISSING_MANDATORY_FIELDS_PATH = "d:/Personal/astrosat-visualization-pipeline/data/dlq/missing_mandatory_fields.csv"
RAW_MANDATORY_COLS = ['Raw_Target_Name','RA_Deg','DEC_Deg']


def load_raw_data(raw_data_path: str, structured_no_nans_path: str , missing_mandatory_fields_path: str, raw_mandatory_cols: list[str], chunk_size = 10) -> None:
    """Safely loads data chunks using Pandas."""
    if not os.path.exists(raw_data_path):
        raise FileNotFoundError(f"Could not find data at: {raw_data_path}")
    # create the output csv files
    structured_no_nans_path = generate_timestamped_path(structured_no_nans_path)
    missing_mandatory_fields_path = generate_timestamped_path(missing_mandatory_fields_path)
    print(f"Loading data from {raw_data_path} in chunks of size: {chunk_size}")
    for chunk in pd.read_csv(raw_data_path, chunksize=chunk_size):
        stream_chunks_to_path(positive_path=structured_no_nans_path, negative_path=missing_mandatory_fields_path, chunk = chunk, mandatory_columns = raw_mandatory_cols)


if __name__ == "__main__":
    print("Proceeding with Data Cleaning...")
    load_raw_data(RAW_DATA_PATH,STRUCTURED_NO_NANS_PATH,MISSING_MANDATORY_FIELDS_PATH, RAW_MANDATORY_COLS)
    print("Data has been cleaned and NaN values separated. Proceeding with Processing...")