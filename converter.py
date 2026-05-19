#!/usr/bin/env python3
"""
Simple script to convert Parquet files to CSV for Power BI
"""

import pandas as pd
import pyarrow.parquet as pq
import glob
import os

def convert_parquet_to_csv():
    print("=" * 50)
    print("CONVERTING PARQUET TO CSV FOR POWER BI")
    print("=" * 50)
    
    # Create output directory
    os.makedirs("./powerbi_data", exist_ok=True)
    
    # Copy files from Docker if needed
    print("\n1. Copying files from Docker...")
    os.system("docker cp spark-master:/tmp/data/stocks_kpi/ ./powerbi_data/kpi_parquet/ 2>nul")
    os.system("docker cp spark-master:/tmp/data/stocks_ohlc/ ./powerbi_data/ohlc_parquet/ 2>nul")
    
    # Convert KPI files
    print("\n2. Converting KPI data...")
    kpi_files = glob.glob("./powerbi_data/kpi_parquet/*.parquet")
    
    if kpi_files:
        print(f"   Found {len(kpi_files)} KPI Parquet files")
        kpi_dfs = []
        
        for file in kpi_files:
            try:
                df = pq.read_table(file).to_pandas()
                kpi_dfs.append(df)
                print(f"   ✓ Read {len(df)} rows from {os.path.basename(file)}")
            except Exception as e:
                print(f"   ✗ Error reading {file}: {e}")
        
        if kpi_dfs:
            kpi_df = pd.concat(kpi_dfs, ignore_index=True)
            kpi_df.to_csv("./powerbi_data/stocks_kpi.csv", index=False)
            print(f"   ✅ Saved {len(kpi_df)} rows to ./powerbi_data/stocks_kpi.csv")
    
    # Convert OHLC files
    print("\n3. Converting OHLC data...")
    ohlc_files = glob.glob("./powerbi_data/ohlc_parquet/*.parquet")
    
    if ohlc_files:
        print(f"   Found {len(ohlc_files)} OHLC Parquet files")
        ohlc_dfs = []
        
        for file in ohlc_files:
            try:
                df = pq.read_table(file).to_pandas()
                ohlc_dfs.append(df)
                print(f"   ✓ Read {len(df)} rows from {os.path.basename(file)}")
            except Exception as e:
                print(f"   ✗ Error reading {file}: {e}")
        
        if ohlc_dfs:
            ohlc_df = pd.concat(ohlc_dfs, ignore_index=True)
            ohlc_df.to_csv("./powerbi_data/stocks_ohlc.csv", index=False)
            print(f"   ✅ Saved {len(ohlc_df)} rows to ./powerbi_data/stocks_ohlc.csv")
    
    # Show summary
    print("\n" + "=" * 50)
    print("CONVERSION COMPLETE!")
    print("=" * 50)
    
    csv_files = glob.glob("./powerbi_data/*.csv")
    for csv_file in csv_files:
        if os.path.exists(csv_file):
            df = pd.read_csv(csv_file)
            print(f"📊 {os.path.basename(csv_file)}: {len(df)} rows, {len(df.columns)} columns")
    
    print("\n📁 Files are ready for Power BI in: ./powerbi_data/")
    print("   - df.csv")
    print("   - hist_df.csv")

if __name__ == "__main__":
    # Install required packages if missing
    try:
        import pandas as pd
        import pyarrow.parquet as pq
    except ImportError:
        print("Installing required packages...")
        import subprocess
        subprocess.check_call(["pip", "install", "pandas", "pyarrow"])
    
    convert_parquet_to_csv()