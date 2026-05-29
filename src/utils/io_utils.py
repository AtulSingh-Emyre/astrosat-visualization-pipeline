import os
from pathlib import Path
import numpy as np
import pandas as pd
from datetime import datetime

def generate_timestamped_path(target_filepath: str) -> str:
    Path(target_filepath).parent.mkdir(exist_ok=True,parents=True)
    path_obj = Path(target_filepath)
    if(path_obj.exists()):
       timestamp = datetime.now().strftime("%Y%m%d_%H%M%S") 
       new_file_name = f"{path_obj.stem}_{timestamp}.{path_obj.suffix}"
       path_obj = path_obj.parent / new_file_name
    return str(path_obj)

def stream_chunks_to_path(positive_path, negative_path, chunk, mandatory_columns):
    # check if file exists:
    is_first_processed_chunk, is_first_malformed_chunk = not os.path.exists(positive_path), not os.path.exists(negative_path)
        # 1. Base check: Identify standard NaN values across ALL requested columns
    is_nan_mask = chunk[mandatory_columns].isna()

    # 2. Advanced check: Identify 'inf' values ONLY on columns that are numeric
    # This prevents the text columns (like Simbad_Official_Name) from crashing the function
    for col in mandatory_columns:
        if pd.api.types.is_numeric_dtype(chunk[col]):
            is_nan_mask[col] = is_nan_mask[col] | np.isinf(chunk[col])

    # 3. Collapse the boolean grid horizontally into a single 1D row mask
    is_invalid_row = is_nan_mask.any(axis=1)
    if is_invalid_row.any():
        chunk[is_invalid_row].to_csv(negative_path, mode ='w' if is_first_malformed_chunk else 'a', index = False, header = is_first_malformed_chunk)
    if (~is_invalid_row).any():
        chunk[~is_invalid_row].to_csv(positive_path, mode ='w' if is_first_processed_chunk else 'a', index = False, header = is_first_processed_chunk)

 