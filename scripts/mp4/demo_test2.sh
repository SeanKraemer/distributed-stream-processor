#!/bin/bash
# Test 2: Exactly-once under failures
# This is the same as Test 1 (Application 1: grep+count) but we'll kill a task mid-run
#
# Requirements:
# - Run Application 1 on Dataset 1
# - Exactly-once enabled
# - INPUT_RATE = 100 tuples/sec
# - Kill one task mid-run: grep (stage 1, stateless) or count (stage 2, holds the counts)
#
# Usage: ./scripts/mp4/demo_test2.sh [PATTERN] [COLUMN] [grep|count]
# - Results should match failure-free run (no duplicates, no missing)

PATTERN="${1:-STOP}"
COLUMN="${2:-4}"
KILL_OP="${3:-grep}"

echo "🧪 Test 2: Exactly-once under failures"
echo "Pattern: $PATTERN"
echo "Column: $COLUMN"
echo "Task to kill: $KILL_OP"
echo ""
echo "⚠️  This test runs the same job as Test 1"
echo "   A task will be killed mid-run to test exactly-once semantics"
echo ""

# Demo spec requires Ntasks_per_stage = 3
# Submit the job
docker exec node1 ./rainstorm-cli \
    2 \
    3 \
    grep \
    --pattern="$PATTERN" --column=$COLUMN \
    count \
    dataset1.csv \
    output2.txt \
    true \
    false \
    100 \
    10 \
    50

echo ""
echo "✅ Job submitted!"
echo ""

# Wait for tasks to start (need longer wait - tasks take ~20 seconds to start after job submission)
echo "⏳ Waiting 25 seconds for tasks to start and begin processing..."
sleep 25

# Get task list and find a task to kill
echo ""
echo "📋 Getting task list..."

LEADER_HOST="node1"
RAINSTORM_PORT=8002

# Retry loop to find the task
MAX_RETRIES=5
RETRY_DELAY=5
TARGET_TASK=""

for i in $(seq 1 $MAX_RETRIES); do
    # Get list of tasks
    TASK_LIST=$(docker exec node1 sh -c "echo '{\"type\":\"list_tasks\",\"sender\":\"client\",\"payload\":{}}' | nc -w 5 localhost $RAINSTORM_PORT" 2>/dev/null)

    if [ -z "$TASK_LIST" ]; then
        echo "   Attempt $i/$MAX_RETRIES: Failed to connect to leader"
        if [ $i -lt $MAX_RETRIES ]; then
            sleep $RETRY_DELAY
            continue
        fi
    fi

    echo "   Attempt $i/$MAX_RETRIES - Task list: $TASK_LIST"

    # Parse the task list to find a running $KILL_OP task
    TARGET_TASK=$(echo "$TASK_LIST" | python3 -c "
import json, sys
try:
    data = json.load(sys.stdin)
    tasks = data.get('tasks', [])
    if tasks is None:
        tasks = []
    for t in tasks:
        op_exe = t.get('op_exe', '')
        state = t.get('state', '')
        vm = t.get('vm', '')
        pid = t.get('pid', 0)
        if '$KILL_OP' in op_exe and state == 'running' and pid > 0:
            print(f'{vm}|{pid}')
            break
except Exception as e:
    print(f'Error: {e}', file=sys.stderr)
" 2>/dev/null)

    if [ -n "$TARGET_TASK" ]; then
        echo "   ✅ Found $KILL_OP task!"
        break
    fi

    echo "   No running $KILL_OP task found yet, retrying in ${RETRY_DELAY}s..."
    if [ $i -lt $MAX_RETRIES ]; then
        sleep $RETRY_DELAY
    fi
done

if [ -z "$TARGET_TASK" ]; then
    echo "❌ Failed to find a running $KILL_OP task after $MAX_RETRIES attempts"
    echo ""
    echo "📋 Manual steps for Test 2:"
    echo "   1. Use list_tasks to get task info"
    echo "   2. Kill a $KILL_OP task using kill_task"
    echo "   3. Verify task restarts and results match Test 1"
    exit 1 # Nothing was killed, so this run proves nothing.
fi

KILL_VM=$(echo "$TARGET_TASK" | cut -d'|' -f1)
KILL_PID=$(echo "$TARGET_TASK" | cut -d'|' -f2)

echo ""
echo "💀 Killing $KILL_OP task:"
echo "   VM: $KILL_VM"
echo "   PID: $KILL_PID"

# Send kill command
docker exec node1 sh -c "echo '{\"type\":\"kill_task\",\"sender\":\"client\",\"payload\":{\"vm\":\"$KILL_VM\",\"pid\":$KILL_PID}}' | nc -w 5 localhost $RAINSTORM_PORT" 2>/dev/null

echo ""
echo "✅ Kill command sent!"
echo "   The leader should detect the failure and restart the task"
echo ""
echo "📋 Post-test verification:"
echo "   1. Check logs for 'TASK FAILED' and 'TASK START' messages"
echo "   2. Compare output2.txt with output1.txt (Test 1 baseline)"
echo "   3. Results should be identical (exactly-once semantics)"
