#!/usr/bin/env python3
"""
Convert Parquet to CSV AND upload to HDFS
"""
import pandas as pd
import pyarrow.parquet as pq
import glob
import os
import subprocess
import sys

def run_docker_command(cmd):
    """Run command in Docker container"""
    try:
        result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
        return result.returncode == 0, result.stdout, result.stderr
    except Exception as e:
        return False, "", str(e)

def check_hdfs_connection():
    """Test HDFS connection"""
    print("🔍 Testing HDFS connection...")
    success, stdout, stderr = run_docker_command(
        "docker exec spark-master hdfs dfs -ls /"
    )
    
    if success:
        print("✅ HDFS connection successful")
        return True
    else:
        print("❌ HDFS connection failed")
        print(f"   Error: {stderr[:100]}")
        return False

def upload_to_hdfs(local_path, hdfs_path):
    """Upload files to HDFS"""
    print(f"📤 Uploading {local_path} to HDFS:{hdfs_path}")
    
    # Create directory in HDFS
    run_docker_command(
        f"docker exec spark-master hdfs dfs -mkdir -p {hdfs_path}"
    )
    
    # Upload files
    success, stdout, stderr = run_docker_command(
        f"docker exec spark-master hdfs dfs -put {local_path}/* {hdfs_path}/ 2>&1"
    )
    
    if success:
        print(f"✅ Uploaded to HDFS:{hdfs_path}")
        
        # Count files
        success, stdout, stderr = run_docker_command(
            f"docker exec spark-master hdfs dfs -ls {hdfs_path}"
        )
        if success:
            file_count = len([line for line in stdout.split('\n') if 'part-' in line])
            print(f"   📊 {file_count} files uploaded")
    else:
        print(f"❌ Upload failed: {stderr[:100]}")

def convert_parquet_to_csv():
    """Convert Parquet files to CSV"""
    print("=" * 60)
    print("CONVERTING PARQUET TO CSV FOR POWER BI")
    print("=" * 60)
    
    # Create directories
    os.makedirs("./powerbi_data", exist_ok=True)
    os.makedirs("./powerbi_data/parquet", exist_ok=True)
    os.makedirs("./powerbi_data/csv", exist_ok=True)
    os.makedirs("./powerbi_data/hdfs_uploads", exist_ok=True)
    
    # Copy files from Docker
    print("\n1. 📥 Copying files from Docker...")
    folders = [
        ("/tmp/data/stocks_kpi/", "kpi"),
        ("/tmp/data/stocks_ohlc/", "ohlc"),
        ("/tmp/stream_data/stocks_kpi/", "stream_kpi"),  # New streaming location
    ]
    
    for docker_path, local_name in folders:
        print(f"   Copying {docker_path}...")
        run_docker_command(
            f"docker cp spark-master:{docker_path} ./powerbi_data/parquet/{local_name}/ 2>nul"
        )
    
    # Find all Parquet files
    all_parquet_files = glob.glob("./powerbi_data/parquet/**/*.parquet", recursive=True)
    print(f"\n2. 📊 Found {len(all_parquet_files)} Parquet files total")
    
    # Group by type
    kpi_files = [f for f in all_parquet_files if 'kpi' in f.lower()]
    ohlc_files = [f for f in all_parquet_files if 'ohlc' in f.lower()]
    
    # Convert KPI
    if kpi_files:
        print(f"\n3. 🔄 Converting {len(kpi_files)} KPI files...")
        kpi_dfs = []
        
        for file in kpi_files[:10]:  # Limit to 10 files for memory
            try:
                df = pq.read_table(file).to_pandas()
                kpi_dfs.append(df)
                print(f"   ✓ {os.path.basename(file)}: {len(df)} rows")
            except Exception as e:
                print(f"   ✗ Error: {e}")
        
        if kpi_dfs:
            kpi_df = pd.concat(kpi_dfs, ignore_index=True)
            csv_path = "./powerbi_data/csv/stocks_kpi.csv"
            kpi_df.to_csv(csv_path, index=False)
            print(f"   ✅ Saved {len(kpi_df)} rows to {csv_path}")
            
            # Also save as Parquet for HDFS upload
            parquet_path = "./powerbi_data/hdfs_uploads/stocks_kpi.parquet"
            kpi_df.to_parquet(parquet_path, index=False)
    
    # Convert OHLC
    if ohlc_files:
        print(f"\n4. 🔄 Converting {len(ohlc_files)} OHLC files...")
        ohlc_dfs = []
        
        for file in ohlc_files[:10]:  # Limit to 10 files
            try:
                df = pq.read_table(file).to_pandas()
                ohlc_dfs.append(df)
                print(f"   ✓ {os.path.basename(file)}: {len(df)} rows")
            except Exception as e:
                print(f"   ✗ Error: {e}")
        
        if ohlc_dfs:
            ohlc_df = pd.concat(ohlc_dfs, ignore_index=True)
            csv_path = "./powerbi_data/csv/stocks_ohlc.csv"
            ohlc_df.to_csv(csv_path, index=False)
            print(f"   ✅ Saved {len(ohlc_df)} rows to {csv_path}")
            
            # Also save as Parquet for HDFS upload
            parquet_path = "./powerbi_data/hdfs_uploads/stocks_ohlc.parquet"
            ohlc_df.to_parquet(parquet_path, index=False)
    
    # UPLOAD TO HDFS
    print("\n" + "=" * 60)
    print("UPLOADING TO HDFS")
    print("=" * 60)
    
    if check_hdfs_connection():
        # Upload CSV files
        upload_to_hdfs("./powerbi_data/csv", "/data/csv")
        
        # Upload Parquet files
        upload_to_hdfs("./powerbi_data/hdfs_uploads", "/data/parquet")
        
        # Upload original streaming data
        run_docker_command(
            "docker exec spark-master hdfs dfs -mkdir -p /data/original"
        )
        run_docker_command(
            "docker exec spark-master hdfs dfs -put /tmp/data/stocks_kpi/* /data/original/ 2>&1"
        )
        
        print("\n🌐 Check HDFS UI: http://localhost:9870")
        print("   Browse to: /data/csv/ and /data/parquet/")
    else:
        print("\n⚠️  Skipping HDFS upload (connection failed)")
        print("   CSV files are ready in: ./powerbi_data/csv/")
    
    # Show summary
    print("\n" + "=" * 60)
    print("SUMMARY")
    print("=" * 60)
    
    print("\n📁 LOCAL FILES:")
    for root, dirs, files in os.walk("./powerbi_data"):
        level = root.replace("./powerbi_data", "").count(os.sep)
        indent = " " * 2 * level
        print(f"{indent}📂 {os.path.basename(root) or 'powerbi_data'}/")
        subindent = " " * 2 * (level + 1)
        for file in files[:5]:  # Show first 5 files
            if file.endswith(('.csv', '.parquet')):
                filepath = os.path.join(root, file)
                size = os.path.getsize(filepath) / 1024
                print(f"{subindent}📄 {file} ({size:.1f} KB)")
    
    print("\n🚀 For Power BI:")
    print("   1. Open Power BI Desktop")
    print("   2. Get Data → Text/CSV")
    print("   3. Load: ./powerbi_data/csv/stocks_kpi.csv")
    print("   4. Load: ./powerbi_data/csv/stocks_ohlc.csv")

if __name__ == "__main__":
    # Install dependencies
    try:
        import pandas as pd
        import pyarrow.parquet as pq
    except ImportError:
        print("📦 Installing dependencies...")
        subprocess.check_call([sys.executable, "-m", "pip", "install", "pandas", "pyarrow"])
    
    # Run conversion and upload
    convert_parquet_to_csv()