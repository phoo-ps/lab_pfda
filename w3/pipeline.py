"""Ingestion pipeline for the NYC green taxi data (July to September 2026).

Download  ->  Ingest  ->  Validate  ->  Preprocess  ->  Store

Download is done by get_tlc_data.py. You write ingest, validate, preprocess
and main(). store() is given.
Run from the w3 folder:  python pipeline.py

Functions only define things. Nothing runs when this file is imported; the
work starts in main(), guarded by the __name__ check at the bottom.
"""

from pathlib import Path

import pandas as pd
from helpers import check_duplicates, check_missing, save_to_database
from schema import SCHEMA


def ingest(path):
    """Stage 1, Ingest: read one file into a DataFrame."""
    # Read the parquet file, add a source_file column, return the DataFram
    df = pd.read_parquet(path)
    df["source_file"] = Path(path).name
    return df

#def ingest(paht: Path) -> pd.DataFrame:
   # df = pd.read_parquet(path)
   # df["source_file"] = path.name
   # return df


def validate(df, schema):
    """Stage 2, Validate: list the columns in schema that df does not have."""
    # Return a list of names. An empty list means the file passes
    missing = []
    for name in schema:
        if name not in df.columns:
            missing.append(name)
    return missing

#def validate(df: pd.DataFrame, schema: dict) -> list[str]:
#  missing = []
# for column in schema:
#.   if column not in df.columns:
#         missing.append(column)
# return missing


def preprocess(frames):
    """Stage 3, Preprocess: make one table from the files."""
    # Combine the files, remove duplicate rows, return the table
    merged = pd.concat(frames, ignore_index=True)
    return merged.drop_duplicates()

#def preprocess(frames: list[pd.DataFrame]):
# merged_df = pd.concat(frames)
#return merged_df.drop_duplicates()

def store(df):
    """Stage 4, Store: save the table to files and to the database."""
    Path("data/processed").mkdir(parents=True, exist_ok=True)
    df.to_parquet("data/processed/green_2026_q3.parquet", index=False)
    df.to_csv("data/processed/green_2026_q3.csv", index=False)
    save_to_database(df)


def main():
    """Connect the stages."""
    frames = []

    for path in sorted(Path("data/raw").glob("*.parquet")):
        df = ingest(path)
        missing = validate(df, SCHEMA)
        if missing:
            print(path.name, "skipped, missing:", missing)
            continue
        print(path.name, len(df), "rows,", check_missing(df), "missing values,",
              check_duplicates(df), "duplicates")
        frames.append(df)  # Ingest and validate each file; keep the files that pass

    # Preprocess the files that passed, then store the result
    merged = preprocess(frames)
    print("merged", len(merged), "rows")
    store(merged)

#alternative way
#months = range(1,13)
#paths = [f"green_tripdata_2026_{month:02d}.parquet" for month in months]
#for path in paths:
  #......


if __name__ == "__main__":
    main()
