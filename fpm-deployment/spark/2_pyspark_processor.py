import json
import time
import numpy as np
import pandas as pd
from collections import deque
from xgboost import XGBClassifier
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# 1. Load Version-Proof Model & Scaler Metadata
MODEL_PATH = '/opt/model/xgb_model.json'
META_PATH = '/opt/model/bundle_meta.json'

with open(META_PATH, 'r') as f:
    meta = json.load(f)

model = XGBClassifier()
model.load_model(MODEL_PATH)

scaler_center = np.array(meta['center'], dtype=np.float64)
scaler_scale = np.array(meta['scale'], dtype=np.float64)
multipliers = np.array(meta['class_multipliers'], dtype=np.float64)
feature_cols = meta['feature_columns']
class_map = {int(k): v for k, v in meta['class_mapping'].items()}

# Stateful 5-step sliding window buffer per machine (resets automatically on tool change)
history_buffer = deque(maxlen=5)

schema = StructType([
    StructField('machine_id', StringType()),
    StructField('event_ts', StringType()),
    StructField('loop_iteration', IntegerType()),
    StructField('UDI', IntegerType()),
    StructField('Product ID', StringType()),
    StructField('Type', StringType()),
    StructField('Air temperature [K]', DoubleType()),
    StructField('Process temperature [K]', DoubleType()),
    StructField('Rotational speed [rpm]', DoubleType()),
    StructField('Torque [Nm]', DoubleType()),
    StructField('Tool wear [min]', DoubleType()),
    StructField("actual_failure", IntegerType()),
])

spark = (
    SparkSession.builder
    .appName('FPM-Forecasting-Stream')
    .config('spark.cassandra.connection.host', 'cassandra')
    .config('spark.cassandra.connection.port', '9042')
    .getOrCreate()
)
spark.sparkContext.setLogLevel('WARN')

raw_stream = (
    spark.readStream
    .format('kafka')
    .option('kafka.bootstrap.servers', 'kafka:29092')
    .option('subscribe', 'ai4i-sensor-stream')
    .option('startingOffsets', 'latest')
    .load()
)

parsed_stream = (
    raw_stream
    .select(from_json(col('value').cast('string'), schema).alias('data'))
    .select('data.*')
)

def score_and_sink_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return

    pdf = batch_df.toPandas()
    output_rows = []
    type_map = {'L': 0, 'M': 1, 'H': 2}

    for _, row in pdf.iterrows():
        t0 = time.perf_counter()

        # Reset cycle buffer if tool wear drops (new cutting tool installed or CSV looped)
        if len(history_buffer) > 0 and row['Tool wear [min]'] < history_buffer[-1]['Tool wear [min]']:
            history_buffer.clear()

        history_buffer.append(row.to_dict())
        win_df = pd.DataFrame(list(history_buffer))

        # Causal Temporal & Trajectory Features
        torque_roll_mean = win_df['Torque [Nm]'].mean()
        torque_roll_std = win_df['Torque [Nm]'].std(ddof=1) if len(win_df) > 1 else 0.0
        proc_temp_roll_mean = win_df['Process temperature [K]'].mean()

        tool_wear_rate = (win_df['Tool wear [min]'].iloc[-1] - win_df['Tool wear [min]'].iloc[-2]) if len(win_df) > 1 else 0.0
        torque_delta = (win_df['Torque [Nm]'].iloc[-1] - win_df['Torque [Nm]'].iloc[-2]) if len(win_df) > 1 else 0.0
        temp_rise_rate = (win_df['Process temperature [K]'].iloc[-1] - win_df['Process temperature [K]'].iloc[-2]) if len(win_df) > 1 else 0.0
        torque_lag1 = win_df['Torque [Nm]'].iloc[-2] if len(win_df) > 1 else row['Torque [Nm]']
        rpm_lag1 = win_df['Rotational speed [rpm]'].iloc[-2] if len(win_df) > 1 else row['Rotational speed [rpm]']

        # Domain Physics Features
        power_w = row['Torque [Nm]'] * (row['Rotational speed [rpm]'] * (2 * np.pi / 60))
        temp_diff = row['Process temperature [K]'] - row['Air temperature [K]']
        overstrain_idx = row['Tool wear [min]'] * row['Torque [Nm]']
        friction_idx = row['Tool wear [min]'] * row['Rotational speed [rpm]']
        load_ratio = row['Torque [Nm]'] / (row['Rotational speed [rpm]'] + 1e-5)

        feature_row = {
            'Type': type_map.get(row['Type'], 0),
            'Air temperature K': row['Air temperature [K]'],
            'Process temperature K': row['Process temperature [K]'],
            'Rotational speed rpm': row['Rotational speed [rpm]'],
            'Torque Nm': row['Torque [Nm]'],
            'Tool wear min': row['Tool wear [min]'],
            'Torque_Rolling_Mean': torque_roll_mean,
            'Torque_Rolling_Std': torque_roll_std,
            'Process_Temp_Rolling_Mean': proc_temp_roll_mean,
            'Tool_Wear_Rate': tool_wear_rate,
            'Torque_Delta': torque_delta,
            'Temp_Rise_Rate': temp_rise_rate,
            'Torque_Lag1': torque_lag1,
            'Rotational_Speed_Lag1': rpm_lag1,
            'Power_W': power_w,
            'Temp_Diff': temp_diff,
            'Overstrain_Index': overstrain_idx,
            'Friction_Index': friction_idx,
            'Load_Ratio': load_ratio
        }

        X_vec = np.array([[feature_row[c] for c in feature_cols]], dtype=np.float64)
        X_scaled = (X_vec - scaler_center) / scaler_scale

        raw_probs = model.predict_proba(X_scaled)[0]
        cal_probs = (raw_probs * multipliers) / np.sum(raw_probs * multipliers)
        pred_cls = int(np.argmax(cal_probs))
        latency_ms = (time.perf_counter() - t0) * 1000.0

        output_rows.append({
            'machine_failure': int(row['actual_failure']) if pd.notna(row.get('actual_failure')) else 0,
            'machine_id': row['machine_id'],
            'event_ts': pd.to_datetime(row['event_ts']),
            'loop_iteration': int(row['loop_iteration']),
            'udi': int(row['UDI']),
            'product_type': row['Type'],
            'air_temp_k': float(row['Air temperature [K]']),
            'process_temp_k': float(row['Process temperature [K]']),
            'rotational_speed_rpm': float(row['Rotational speed [rpm]']),
            'torque_nm': float(row['Torque [Nm]']),
            'tool_wear_min': float(row['Tool wear [min]']),
            'power_w': float(power_w),
            'temp_diff': float(temp_diff),
            'overstrain_index': float(overstrain_idx),
            'torque_rolling_std': float(torque_roll_std),
            'forecast_class': pred_cls,
            'forecast_label': class_map[pred_cls],
            'prob_normal': float(cal_probs[0]),
            'prob_warning': float(cal_probs[1]),
            'prob_high_risk': float(cal_probs[2]),
            'inference_latency_ms': float(latency_ms),
        })

    out_spark_df = spark.createDataFrame(pd.DataFrame(output_rows))
    (
        out_spark_df.write
        .format('org.apache.spark.sql.cassandra')
        .mode('append')
        .options(table='forecast_telemetry', keyspace='fpm_keyspace')
        .save()
    )
    print(f"Batch {batch_id}: Scored & persisted {len(output_rows)} records | Latest Forecast: {output_rows[-1]['forecast_label']}")

query = (
    parsed_stream.writeStream
    .foreachBatch(score_and_sink_batch)
    .option('checkpointLocation', '/tmp/fpm_checkpoints')
    .trigger(processingTime='1 second')
    .start()
)

query.awaitTermination()