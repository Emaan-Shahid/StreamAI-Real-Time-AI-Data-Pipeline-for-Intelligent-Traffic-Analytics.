#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/.."
export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
export PYTHONPATH="$(pwd)"

pkill -f stream_processor.py || true
pkill -f producer.py || true
pkill -f "uvicorn backend.main" || true
pkill -f "streamlit run" || true
rm -rf /tmp/streamai_checkpoints

echo ">>> Training model"
python ml/train.py > /content/train.log 2>&1

echo ">>> Starting Spark"
nohup python spark/stream_processor.py > /content/spark.log 2>&1 &
for i in $(seq 1 60); do
  grep -q "Streaming job started" /content/spark.log && break
  sleep 3
done
sleep 10

echo ">>> Starting producer"
nohup python kafka/producer.py --interval 1 --inject-bad > /content/producer.log 2>&1 &

echo ">>> Starting API"
nohup uvicorn backend.main:app --host 0.0.0.0 --port 8000 > /content/api.log 2>&1 &
sleep 6

echo ">>> Starting dashboard"
nohup streamlit run dashboard/app.py --server.port 8501 --server.headless true \
  --server.enableCORS false --server.enableXsrfProtection false > /content/streamlit.log 2>&1 &
[ -f /content/cloudflared ] || { wget -q https://github.com/cloudflare/cloudflared/releases/latest/download/cloudflared-linux-amd64 -O /content/cloudflared; chmod +x /content/cloudflared; }
nohup /content/cloudflared tunnel --url http://localhost:8501 > /content/cloudflared.log 2>&1 &
sleep 12

echo ">>> Health:"; curl -s localhost:8000/health; echo
echo ">>> Dashboard URL:"
grep -o "https://[a-z0-9-]*\.trycloudflare\.com" /content/cloudflared.log | head -1