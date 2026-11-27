import os
import json
import time
import argparse
import pandas as pd
from datetime import datetime, timezone
from kafka import KafkaProducer

def run_looping_producer(csv_path, bootstrap_servers, topic, interval_sec):
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"Dataset not found at: {csv_path}")

    df = pd.read_csv(csv_path)
    required_cols = [
        'UDI', 'Product ID', 'Type', 'Air temperature [K]',
        'Process temperature [K]', 'Rotational speed [rpm]',
        'Torque [Nm]', 'Tool wear [min]'
    ]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise ValueError(f"Synthetic CSV is missing required AI4I columns: {missing}")

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

    loop_iteration = 1
    print(f"Loaded {len(df)} rows from {csv_path}. Streaming infinitely to '{topic}' every {interval_sec}s...")

    try:
        while True:
            for idx, row in df.iterrows():
                payload = {
                    'machine_id': 'MILLING_UNIT_01',
                    'event_ts': datetime.now(timezone.utc).isoformat(),
                    'loop_iteration': loop_iteration,
                    'UDI': int(row['UDI']),
                    'Product ID': str(row['Product ID']),
                    'Type': str(row['Type']),
                    'Air temperature [K]': float(row['Air temperature [K]']),
                    'Process temperature [K]': float(row['Process temperature [K]']),
                    'Rotational speed [rpm]': float(row['Rotational speed [rpm]']),
                    'Torque [Nm]': float(row['Torque [Nm]']),
                    'Tool wear [min]': float(row['Tool wear [min]']),
                    'actual_failure': int(row['Machine failure']) if 'Machine failure' in df.columns else -1
                }
                producer.send(topic, value=payload)
                print(
                    f"[Loop {loop_iteration} | Row {idx+1}/{len(df)}] "
                    f"Wear={payload['Tool wear [min]']}m | Torque={payload['Torque [Nm]']}Nm | "
                    f"RPM={payload['Rotational speed [rpm]']}"
                )
                time.sleep(interval_sec)

            producer.flush()
            print(f"--- Completed Loop #{loop_iteration}. Restarting dataset seamlessly ---")
            loop_iteration += 1

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.close()

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--csv', default='data/synthetic_ai4i_demo.csv', help='Path to AI-generated AI4I CSV')
    parser.add_argument('--broker', default='localhost:9092', help='Kafka bootstrap server')
    parser.add_argument('--topic', default='ai4i-sensor-stream', help='Kafka topic name')
    parser.add_argument('--rate', type=float, default=1.0, help='Seconds between streamed readings')
    args = parser.parse_args()

    run_looping_producer(args.csv, args.broker, args.topic, args.rate)