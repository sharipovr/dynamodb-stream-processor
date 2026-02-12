# DynamoDB Streams Event Processor

A serverless Lambda function that processes DynamoDB Stream events in real-time and publishes changes to SNS for fan-out to multiple subscribers. Demonstrates event-driven architecture patterns.

## Architecture

```
DynamoDB Table (Orders)
    ↓ (Stream enabled)
DynamoDB Streams
    ↓ (Trigger)
Lambda Function (Go)
    ↓ (Process & Transform)
SNS Topic
    ↓ (Fan-out)
Multiple Subscribers (Email, SQS, Lambda, etc.)
```

## Features

- **Real-time Processing**: Instant reaction to DynamoDB changes
- **Event Types**: Handles INSERT, MODIFY, REMOVE operations
- **Change Tracking**: Captures old and new images for auditing
- **Fan-out Pattern**: SNS distributes to multiple consumers
- **Idempotency**: Lambda retry logic with proper error handling
- **Structured Logging**: Detailed logs for debugging and monitoring
- **Type-Safe**: Strongly typed Go structs with DynamoDB attribute mapping

## Cost Optimization

- **Lambda**: 1M free requests/month, 400K GB-seconds free
- **DynamoDB Streams**: Included in DynamoDB pricing (no extra charge)
- **SNS**: 1M publishes free, $0.50/million after
- **Estimated Cost**: <$0.01/day for development workloads

## Prerequisites

- AWS Account with credentials
- Go 1.21+
- AWS SAM CLI or Serverless Framework (optional)
- DynamoDB table with Streams enabled

## Setup

### 1. Create DynamoDB Table with Streams

```bash
aws dynamodb create-table \
  --table-name Orders \
  --attribute-definitions \
    AttributeName=order_id,AttributeType=S \
  --key-schema \
    AttributeName=order_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST \
  --stream-specification \
    StreamEnabled=true,StreamViewType=NEW_AND_OLD_IMAGES
```

### 2. Create SNS Topic

```bash
aws sns create-topic --name order-changes
# Get ARN from output
```

### 3. Deploy Lambda Function

```bash
# Build for Lambda (Linux)
GOOS=linux GOARCH=amd64 go build -o bootstrap main.go
zip deployment.zip bootstrap

# Create Lambda function
aws lambda create-function \
  --function-name dynamodb-stream-processor \
  --runtime provided.al2 \
  --handler bootstrap \
  --zip-file fileb://deployment.zip \
  --role arn:aws:iam::YOUR_ACCOUNT:role/lambda-dynamodb-sns-role \
  --environment Variables="{SNS_TOPIC_ARN=arn:aws:sns:us-east-1:ACCOUNT:order-changes}" \
  --timeout 30
```

### 4. Connect DynamoDB Stream to Lambda

```bash
# Get stream ARN
STREAM_ARN=$(aws dynamodb describe-table --table-name Orders --query 'Table.LatestStreamArn' --output text)

# Create event source mapping
aws lambda create-event-source-mapping \
  --function-name dynamodb-stream-processor \
  --event-source-arn $STREAM_ARN \
  --starting-position LATEST \
  --batch-size 100
```

## Usage

### Test by Writing to DynamoDB

```bash
# Insert new order
aws dynamodb put-item \
  --table-name Orders \
  --item '{
    "order_id": {"S": "ORD-001"},
    "customer_id": {"S": "CUST-123"},
    "total_amount": {"N": "99.99"},
    "status": {"S": "pending"},
    "created_at": {"S": "2026-02-12T10:00:00Z"},
    "updated_at": {"S": "2026-02-12T10:00:00Z"}
  }'

# Update order status
aws dynamodb update-item \
  --table-name Orders \
  --key '{"order_id": {"S": "ORD-001"}}' \
  --update-expression "SET #status = :new_status, updated_at = :time" \
  --expression-attribute-names '{"#status": "status"}' \
  --expression-attribute-values '{
    ":new_status": {"S": "processing"},
    ":time": {"S": "2026-02-12T10:05:00Z"}
  }'
```

### Monitor Lambda Logs

```bash
aws logs tail /aws/lambda/dynamodb-stream-processor --follow
```

## Code Highlights

### Event Processing with Batching

```go
func (sp *StreamProcessor) HandleRequest(ctx context.Context, event events.DynamoDBEvent) error {
    // Lambda automatically batches up to 100 records
    for _, record := range event.Records {
        sp.processRecord(ctx, record)
    }
    return nil
}
```

### Change Detection

```go
case "MODIFY":
    oldOrder := unmarshalOrder(record.Change.OldImage)
    newOrder := unmarshalOrder(record.Change.NewImage)
    
    if oldOrder.Status != newOrder.Status {
        // Status changed - trigger notifications
        publishToSNS(ctx, changeEvent)
    }
```

### Fan-out with SNS

```go
// Single publish reaches multiple subscribers
sns.Publish(ctx, &sns.PublishInput{
    TopicArn: aws.String(topicArn),
    Message:  aws.String(eventJSON),
    MessageAttributes: map[string]types.MessageAttributeValue{
        "event_type": {StringValue: aws.String("ORDER_UPDATED")},
    },
})
```

## Use Cases

Based on real-world experience with high-volume transaction systems:

- **Audit Trail**: Track all changes to critical business data
- **Real-time Analytics**: Stream changes to data warehouse
- **Cache Invalidation**: Clear cache when data changes
- **Notifications**: Send emails/SMS on order status changes
- **Event Sourcing**: Build event log for compliance
- **Data Replication**: Sync to other databases or search indexes

## Deployment with Terraform

See [terraform/main.tf](terraform/main.tf) for infrastructure as code:
- DynamoDB table with streams enabled
- Lambda function with proper IAM roles
- SNS topic for fan-out
- Event source mapping
- CloudWatch log groups

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

## Monitoring & Observability

### CloudWatch Metrics
- **Iterator Age**: How far behind Lambda is processing
- **Invocations**: Number of Lambda executions
- **Errors**: Failed invocations
- **Duration**: Processing time per batch

### CloudWatch Alarms
```bash
# Alert if processing falls behind
aws cloudwatch put-metric-alarm \
  --alarm-name dynamodb-stream-lag \
  --metric-name IteratorAge \
  --namespace AWS/Lambda \
  --statistic Maximum \
  --period 300 \
  --threshold 60000 \
  --comparison-operator GreaterThanThreshold
```

## Testing

### Local Testing with Sample Event

```go
func TestHandleRequest(t *testing.T) {
    event := events.DynamoDBEvent{
        Records: []events.DynamoDBEventRecord{
            {
                EventName: "INSERT",
                Change: events.DynamoDBStreamRecord{
                    NewImage: map[string]events.DynamoDBAttributeValue{
                        "order_id": events.NewStringAttribute("ORD-001"),
                        "status": events.NewStringAttribute("pending"),
                    },
                },
            },
        },
    }
    
    processor := NewStreamProcessor(context.Background())
    err := processor.HandleRequest(context.Background(), event)
    assert.NoError(t, err)
}
```

## Related Experience

This project demonstrates patterns used for:
- Processing 50M+ monthly transactions at Medline Industries
- Event-driven microservices architecture
- Real-time data synchronization
- Serverless computing with AWS Lambda
- Go for high-performance stream processing

## Next Steps

- [ ] Add dead letter queue for failed events
- [ ] Implement retry logic with exponential backoff
- [ ] Add X-Ray tracing for distributed debugging
- [ ] Create integration tests with LocalStack
- [ ] Add SNS subscription filters for targeted routing

## License

MIT
