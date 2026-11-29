#!/usr/bin/env bash
set -euo pipefail
STREAMING_JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar | head -n 1)
exec yarn jar "$STREAMING_JAR" \
  -files /opt/jobs/mapper.py,/opt/jobs/reducer.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input /user/hadoop/raw/ecommerce_dataset_+1m.csv \
  -output /user/hadoop/output/mapreduce_category_count
