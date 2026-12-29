#!/usr/bin/env bash
BASE="http://localhost:3000"

echo "=== 1. Register ==="
RESP=$(curl -s -X POST $BASE/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"username":"smoketest'$(date +%s)'","email":"smoke'$(date +%s)'@test.com","teamName":"Smoke"}')
echo $RESP
TOKEN=$(echo $RESP | grep -o '"token":"[^"]*"' | cut -d'"' -f4)
CID=$(echo $RESP | grep -o '"id":"[^"]*"' | head -1 | cut -d'"' -f4)
echo "Token: ${TOKEN:0:40}..."
echo "ContestantID: $CID"

echo ""
echo "=== 2. Submit Exchange ==="
SRESP=$(curl -s -X POST http://localhost:3001/api/submit \
  -F "code=@scripts/reference-exchange/main.py" \
  -F "language=python" \
  -F "contestantId=$CID")
echo $SRESP
SID=$(echo $SRESP | grep -o '"submissionId":"[^"]*"' | cut -d'"' -f4)
echo "SubmissionID: $SID"

echo ""
echo "=== 3. Waiting for sandbox (30s)... ==="
sleep 30
curl -s http://localhost:3001/api/submission/$SID | grep -o '"status":"[^"]*"'

echo ""
echo "=== 4. Launch Bot Fleet ==="
RRESP=$(curl -s -X POST $BASE/api/run \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"submissionId\":\"$SID\",\"botCount\":30,\"durationSecs\":20}")
echo $RRESP
RID=$(echo $RRESP | grep -o '"runId":"[^"]*"' | cut -d'"' -f4)

echo ""
echo "=== 5. Waiting for run (25s)... ==="
sleep 25
echo "Live metrics:"
curl -s $BASE/api/metrics/$RID/live
echo ""
echo "Leaderboard:"
curl -s $BASE/api/leaderboard