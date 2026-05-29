import os
import numpy as np
import pandas as pd
from src.utils.io_utils import stream_chunks_to_path, generate_timestamped_path

SIMBAD_FETCHED_COORDINATES_PATH = "d:/Personal/astrosat-visualization-pipeline/data/enriched/simbad_fetched_coordinates_path.csv"
FINAL_ENRICHED_TELEMETRY_PATH = "d:/Personal/astrosat-visualization-pipeline/data/enriched/final_enriched_telemetry.csv"
MATH_ANAMOLY_PATH = "d:/Personal/astrosat-visualization-pipeline/data/enriched/math_anomalies.csv"

def compute_spatial_metric(
    ra: pd.Series, dec: pd.Series, simbad_ra: pd.Series, simbad_dec: pd.Series
) -> pd.Series:
    """Calculates the angular separation (drift) in degrees between raw telescope
    coordinates and official SIMBAD catalog coordinates using the Haversine
    formula.
    Accepts pandas Series inputs and returns a vectorized pandas Series output.
    """
    # 1. Defensive programming: Handle edge cases where input series are empty
    if ra.empty:
        return pd.Series(dtype=float)
    # 2. Convert all input degree values to radians for numpy trigonometry
    ra_rad, dec_rad, simbad_ra_rad, simbad_dec_rad = map(
        np.radians, [ra, dec, simbad_ra, simbad_dec]
    )
    # 3. Calculate differences between coordinate vectors
    delta_ra = simbad_ra_rad - ra_rad
    delta_dec = simbad_dec_rad - dec_rad
    # 4. Execute the Haversine trigonometric formula
    a = (
        np.sin(delta_dec / 2.0) ** 2
        + np.cos(dec_rad) * np.cos(simbad_dec_rad) * np.sin(delta_ra / 2.0) ** 2
    )
    # 5. Handle mathematical clipping to prevent floating-point rounding errors
    # (Values slightly above 1.0 due to float precision cause np.arcsin to return NaN)
    a = np.clip(a, 0.0, 1.0)
    angular_separation_rad = 2.0 * np.arcsin(np.sqrt(a))
    # 6. Convert the final radian calculation vector back into degrees
    drift_deg = np.degrees(angular_separation_rad)
    # 7. Explicitly flag division-by-zero or structural invalidities as NaNs
    # (e.g., if any coordinate was input as text or infinity)
    drift_deg = np.where(np.isinf(drift_deg), np.nan, drift_deg)
    return pd.Series(drift_deg, index=ra.index)

def append_metrics_to_data(simbad_fetched_coordinates_path,final_enriched_telemetry_path,math_anomalies_path,chunk_size = 10):
    if not os.path.exists(simbad_fetched_coordinates_path):
        raise FileNotFoundError(f"Could not find data at: {simbad_fetched_coordinates_path}")
    # create the output csv files
    final_enriched_telemetry_path = generate_timestamped_path(final_enriched_telemetry_path)
    math_anomalies_path = generate_timestamped_path(math_anomalies_path)
    mandatory_column = ['Telemetry']
    print(f"Loading data from {simbad_fetched_coordinates_path} in chunks of size: {chunk_size}")
    for chunk in pd.read_csv(simbad_fetched_coordinates_path, chunksize=chunk_size):
        chunk["Telemetry"] = compute_spatial_metric(
            ra=chunk["RA_Deg"],
            dec=chunk["DEC_Deg"],
            simbad_ra=chunk["Simbad_Ra"],
            simbad_dec=chunk["Simbad_Dec"],
        )
        stream_chunks_to_path(positive_path=final_enriched_telemetry_path, negative_path=math_anomalies_path, chunk = chunk, mandatory_columns = mandatory_column)


if __name__ == "__main__":
    append_metrics_to_data(SIMBAD_FETCHED_COORDINATES_PATH,FINAL_ENRICHED_TELEMETRY_PATH,MATH_ANAMOLY_PATH)
    print('data pipelining complete')