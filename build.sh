#!/bin/bash
set -e

echo "🔨 Building Lambda function..."
GOOS=linux GOARCH=amd64 go build -o bootstrap main.go

echo "📦 Creating deployment package..."
zip deployment.zip bootstrap

echo "✅ Deployment package ready: deployment.zip"
echo ""
echo "📤 To deploy, run:"
echo "  aws lambda update-function-code \\"
echo "    --function-name dynamodb-stream-processor \\"
echo "    --zip-file fileb://deployment.zip"
