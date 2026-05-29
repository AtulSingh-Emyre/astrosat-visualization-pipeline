import os
import re
import pandas as pd
from src.utils.io_utils import stream_chunks_to_path, generate_timestamped_path

STRUCTURED_NO_NANS_PATH = "d:/Personal/astrosat-visualization-pipeline/data/staged/structured_no_nans.csv"
REGEX_NORMALIZED_TITLES_PATH = "d:/Personal/astrosat-visualization-pipeline/data/interim/regex_normalized_titles.csv"
MALFORMED_TEXT_PATTERNS_PATH = "d:/Personal/astrosat-visualization-pipeline/data/dlq/malformed_text_patterns.csv"


def clean_target_name(raw_name):
    """Uses RegEx to standardize messy target names to lowercase alphanumeric blocks."""
    # Convert to lowercase
    clean_name = str(raw_name).lower()
    # Remove common extra tags or trailing numbers often appended by instruments
    clean_name = re.sub(r'(_01|_v2|_flare|_snippet|_jet|_core|_cluster|_lmc)', '', clean_name)
    # Remove any remaining underscores, dashes, or spaces
    clean_name = re.sub(r'[/s_/-]+', '', clean_name)
    return clean_name

def process_cleaned_data(structured_no_nans_path: str, regex_normalized_titles: str,malformed_text_patterns_path:str, chunk_size = 10) -> None:
    if not os.path.exists(structured_no_nans_path):
        raise FileNotFoundError(f"Could not find data at: {structured_no_nans_path}")
    regex_normalized_titles = generate_timestamped_path(regex_normalized_titles)
    malformed_text_patterns_path = generate_timestamped_path(malformed_text_patterns_path)
    raw_mandatory_cols = ['Cleaned_Target_Name']
    for chunk in pd.read_csv(structured_no_nans_path,chunksize=chunk_size):
        chunk['Cleaned_Target_Name'] = chunk['Raw_Target_Name'].apply(clean_target_name)
        stream_chunks_to_path(positive_path=regex_normalized_titles, negative_path=malformed_text_patterns_path, chunk = chunk, mandatory_columns = raw_mandatory_cols)
    
if __name__ == "__main__":
    process_cleaned_data(STRUCTURED_NO_NANS_PATH,REGEX_NORMALIZED_TITLES_PATH,MALFORMED_TEXT_PATTERNS_PATH)
    print("Data target name has been processed. Proceeding with Checking with Simbad...")
    
