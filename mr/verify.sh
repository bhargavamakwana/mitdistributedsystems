#!/bin/bash

# Ensure we are in the mr directory
cd "$(dirname "$0")" || exit

echo "🚀 Starting Verification Script..."

# Check if MapReduce output exists
if ! ls mr-out-* 1> /dev/null 2>&1; then
    echo "❌ Error: No mr-out-* files found. Please run ./run_cluster.sh first."
    exit 1
fi

echo "📊 Generating Expected Output (using standard Unix tools)..."
# 1. Read all input files
# 2. Split into words by whitespace
# 3. Strip all non-alphanumeric characters (to match Rust filter)
# 4. Convert to lowercase
# 5. Remove empty lines
# 6. Sort alphabetically
# 7. Count unique occurrences
# 8. Reformat from "count word" to "word count"
# 9. Sort alphabetically again to match MR output
cat ../examples/pg-*.txt | \
    tr -s '[:space:]' '\n' | \
    sed 's/[^a-zA-Z0-9]//g' | \
    tr '[:upper:]' '[:lower:]' | \
    grep -v '^$' | \
    sort | \
    uniq -c | \
    awk '{print $2, $1}' | \
    sort > expected.txt

echo "⚙️  Combining Cluster Output..."
# Combine and sort our cluster's output
cat mr-out-* | sort > actual.txt

echo "🔍 Comparing outputs..."
# Diff the expected vs actual
DIFF_OUTPUT=$(diff expected.txt actual.txt)

if [ -z "$DIFF_OUTPUT" ]; then
    echo "✅ SUCCESS: Your MapReduce WordCount cluster perfectly matches the expected output!"
else
    echo "❌ FAILED: Found differences between expected and actual."
    echo "Here are the first few differences:"
    diff expected.txt actual.txt | head -n 20
fi

echo "🧹 Cleaning up temp files..."
rm -f expected.txt actual.txt
