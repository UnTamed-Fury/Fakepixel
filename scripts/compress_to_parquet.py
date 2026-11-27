#!/usr/bin/env python3
"""
Convert Skyblock MongoDB JSON dumps to ultra-compact Parquet via DuckDB.
Applies:
- Columnar Schema Shredding
- Dictionary Encoding
- Zstandard (ZSTD) Compression (Level 19)
- Row group size optimization for fast query filter pushdown
"""

import os
import sys
import glob
import time
import duckdb

def format_size(bytes_val):
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if bytes_val < 1024.0:
            return f"{bytes_val:.2f} {unit}"
        bytes_val /= 1024.0
    return f"{bytes_val:.2f} PB"

def convert_collection(con, json_path, out_dir):
    base_name = os.path.splitext(os.path.basename(json_path))[0]
    out_parquet = os.path.join(out_dir, f"{base_name}.parquet")
    in_size = os.path.getsize(json_path)
    
    print(f"\n[>>>] Processing {base_name} ({format_size(in_size)})...")
    start = time.time()
    
    # Auto-detect JSON array or newline-delimited JSON, handle deep nesting
    sql = f"""
        COPY (
            SELECT * FROM read_json_auto(
                '{json_path}',
                maximum_object_size = 67108864,
                ignore_errors = true
            )
        )
        TO '{out_parquet}'
        (
            FORMAT PARQUET,
            CODEC 'ZSTD',
            COMPRESSION_LEVEL 19,
            ROW_GROUP_SIZE 100000
        );
    """
    con.execute(sql)
    out_size = os.path.getsize(out_parquet)
    ratio = (1.0 - (out_size / in_size)) * 100.0 if in_size > 0 else 0
    elapsed = time.time() - start
    print(f"[SUCCESS] {format_size(in_size)} -> {format_size(out_size)} ({ratio:.1f}% space saved in {elapsed:.1f}s)")
    
    # Delete original JSON immediately to keep disk clean
    os.remove(json_path)
    print(f"    Cleaned up raw: {json_path}")

def main():
    if len(sys.argv) < 3:
        print("Usage: python3 compress_to_parquet.py <extracted_dir> <output_dir>")
        sys.exit(1)
        
    src_dir = sys.argv[1]
    out_dir = sys.argv[2]
    os.makedirs(out_dir, exist_ok=True)
    
    con = duckdb.connect()
    con.execute("PRAGMA threads = 4;")
    con.execute("PRAGMA preserve_insertion_order = false;")
    
    files = sorted(glob.glob(os.path.join(src_dir, "*.json")), key=os.path.getsize, reverse=True)
    print(f"Found {len(files)} JSON collection(s) to convert.")
    
    for f in files:
        try:
            convert_collection(con, f, out_dir)
        except Exception as e:
            print(f"[ERROR] Failed to convert {f}: {e}")

if __name__ == "__main__":
    main()
