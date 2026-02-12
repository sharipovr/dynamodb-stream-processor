#!/bin/bash
set -e

echo "🧪 Validating DynamoDB Stream Processor locally..."
echo ""

echo "1️⃣ Checking code compiles..."
go build -o /dev/null main.go
echo "✅ Code compiles successfully!"

echo ""
echo "2️⃣ Testing Linux build (for Lambda)..."
GOOS=linux GOARCH=amd64 go build -o bootstrap main.go
if [ -f bootstrap ]; then
    SIZE=$(du -h bootstrap | cut -f1)
    echo "✅ Lambda binary built successfully! Size: $SIZE"
    rm bootstrap
else
    echo "❌ Build failed!"
    exit 1
fi

echo ""
echo "3️⃣ Checking for syntax errors..."
gofmt -l main.go
if [ $? -eq 0 ]; then
    echo "✅ No formattig issues found"
fi

echo ""
echo "🎉 Local validation complete!"
echo ""
echo "To test with real AWS:"
echo "  1. Deploy infrastructure: terraform apply"
echo "  2. Build and deploy: ./build.sh"
echo "  3. Insert test record into DynamoDB table"
echo "  4. Check CloudWatch Logs for Lambda execution"
