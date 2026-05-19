import yfinance as yf
import pandas as pd
import json
import time
from kafka import KafkaProducer
from datetime import datetime

# List of stocks
tickers = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA"]

def fetch_stock_data():
    """Fetch data using your exact logic"""
    df_list = []      # For adjusted returns, KPIs
    hist_list = []    # For candlestick charts
    
    for ticker in tickers:
        stock = yf.Ticker(ticker)
        
        # Raw historical data for candlesticks
        hist = stock.history(period="6mo", interval="1d")
        hist["Ticker"] = ticker
        hist["Date"] = hist.index.strftime('%Y-%m-%d')
        hist_list.append(hist)
        
        # Adjusted data for KPIs
        temp = hist.copy()
        temp["Close"] = temp["Close"]
        temp["Daily_Return"] = temp["Close"].pct_change()
        temp["Cumulative_Return"] = (1 + temp["Daily_Return"]).cumprod()
        temp["Ticker"] = ticker
        temp["Date"] = temp.index.strftime('%Y-%m-%d')
        df_list.append(temp)
    
    # Combine tables
    df = pd.concat(df_list).reset_index(drop=True)
    hist_df = pd.concat(hist_list).reset_index(drop=True)
    
    return df, hist_df

def send_to_kafka(df, hist_df, producer):
    """Send data to Kafka topics"""
    
    # Send KPI data to 'stocks_kpi' topic
    for _, row in df.iterrows():
        kpi_data = {
            "ticker": row["Ticker"],
            "date": row["Date"],
            "close": float(row["Close"]),
            "daily_return": float(row["Daily_Return"]) if pd.notna(row["Daily_Return"]) else 0.0,
            "cumulative_return": float(row["Cumulative_Return"]),
            "volume": int(row["Volume"]) if pd.notna(row["Volume"]) else 0,
            "timestamp": datetime.now().isoformat()
        }
        producer.send("stocks_kpi", value=kpi_data)
    
    # Send OHLC data to 'stocks_ohlc' topic
    for _, row in hist_df.iterrows():
        ohlc_data = {
            "ticker": row["Ticker"],
            "date": row["Date"],
            "open": float(row["Open"]),
            "high": float(row["High"]),
            "low": float(row["Low"]),
            "close": float(row["Close"]),
            "volume": int(row["Volume"]) if pd.notna(row["Volume"]) else 0,
            "timestamp": datetime.now().isoformat()
        }
        producer.send("stocks_ohlc", value=ohlc_data)
    
    print(f"Sent {len(df)} KPI records and {len(hist_df)} OHLC records to Kafka")

def main():
    # Create Kafka producer
    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda x: json.dumps(x).encode('utf-8')
    )
    
    print("Starting Stock Market Data Producer...")
    print("Press Ctrl+C to stop")
    
    try:
        while True:
            print(f"\n[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] Fetching stock data...")
            
            # Fetch data using your logic
            df, hist_df = fetch_stock_data()
            
            # Send to Kafka
            send_to_kafka(df, hist_df, producer)
            
            # Wait 5 minutes before next update
            print("Waiting 5 minutes for next update...")
            time.sleep(300)
            
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()