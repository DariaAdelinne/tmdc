#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs data
rm -f data/bidder-operations.csv

pkill -f 'BidderMonitorProcessorMicroservice.jar' 2>/dev/null || true
pkill -f 'MessageProcessorMicroservice.jar'       2>/dev/null || true
pkill -f 'BiddingProcessorMicroservice.jar'       2>/dev/null || true
pkill -f 'AuctioneerMicroservice.jar'             2>/dev/null || true
sleep 1

# porneste procesorul monitor PRIMUL (trebuie sa fie gata inainte de orice eveniment)
java -jar dist/BidderMonitorProcessorMicroservice.jar > logs/bidder-monitor.log 2>&1 & MONITOR_PID=$!
java -jar dist/MessageProcessorMicroservice.jar       > logs/message-processor.log 2>&1 & MP_PID=$!
java -jar dist/BiddingProcessorMicroservice.jar       > logs/bidding-processor.log 2>&1 & BP_PID=$!
sleep 1

java -jar dist/AuctioneerMicroservice.jar             > logs/auctioneer.log 2>&1 & AUC_PID=$!
sleep 1

for name in Daria Mihai Ioana Andrei Alex; do
  java -jar dist/BidderMicroservice.jar --name "$name" > "logs/bidder-$name.log" 2>&1 &
done

wait "$AUC_PID"
wait "$MP_PID"  || true
wait "$BP_PID"  || true
sleep 1

kill "$MONITOR_PID" 2>/dev/null || true
wait "$MONITOR_PID" 2>/dev/null || true

echo ""
echo "=== LOG MONITOR ==="
cat logs/bidder-monitor.log

echo ""
echo "=== FISIER LOCAL: data/bidder-operations.csv ==="
cat data/bidder-operations.csv
