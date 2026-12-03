# DynamoDB Streams Event Processor

[![CI](https://github.com/sharipovr/dynamodb-stream-processor/actions/workflows/ci.yml/badge.svg)](https://github.com/sharipovr/dynamodb-stream-processor/actions/workflows/ci.yml)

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

## Setup and Run Modes

You can work with this project in two modes:

1. **Infrastructure setup mode**: provision AWS resources (best done with Terraform)
2. **Run mode**: trigger DynamoDB changes and observe Lambda + SNS behavior

## Where Terraform Fits

Terraform starts playing a role when you need to **create or update infrastructure** and when you need to **read deployed resource names/ARNs**.

- **Terraform used**:
  - `terraform init/plan/apply` to provision table/topic/lambda/event mapping/IAM
  - `terraform output` to fetch `TABLE_NAME`, `LAMBDA_NAME`, `TOPIC_ARN`
- **Terraform not used**:
  - During runtime event processing itself (that is DynamoDB Streams → Lambda → SNS)
  - During normal log watching and event triggering with AWS CLI

## Infrastructure Provisioning (Terraform-first)

```bash
cd terraform
terraform init
terraform plan
terraform apply
```

After apply, load outputs:

```bash
TABLE_NAME=$(terraform output -raw dynamodb_table_name)
LAMBDA_NAME=$(terraform output -raw lambda_function_name)
TOPIC_ARN=$(terraform output -raw sns_topic_arn)
```

## End-to-End Run (Already Deployed)

### 1) Load runtime variables (Terminal A)

```bash
cd terraform

TABLE_NAME=$(terraform output -raw dynamodb_table_name)
LAMBDA_NAME=$(terraform output -raw lambda_function_name)
TOPIC_ARN=$(terraform output -raw sns_topic_arn)

echo "TABLE_NAME=$TABLE_NAME"
echo "LAMBDA_NAME=$LAMBDA_NAME"
echo "TOPIC_ARN=$TOPIC_ARN"
```

### 2) Start live logs (Terminal B)

```bash
LAMBDA_NAME=$(cd terraform && terraform output -raw lambda_function_name)
aws logs tail /aws/lambda/"$LAMBDA_NAME" --follow
```

### 3) Ensure SNS has at least one subscriber (email)

```bash
aws sns list-subscriptions-by-topic \
  --topic-arn "$TOPIC_ARN" \
  --query 'Subscriptions[].{Protocol:Protocol,Endpoint:Endpoint,Arn:SubscriptionArn}' \
  --output table
```

If empty:

```bash
aws sns subscribe \
  --topic-arn "$TOPIC_ARN" \
  --protocol email \
  --notification-endpoint your@email.com
```

Confirm subscription from inbox, then rerun the list command.

### 4) Trigger INSERT event

```bash
NOW=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

aws dynamodb put-item \
  --table-name "$TABLE_NAME" \
  --item '{
    "order_id": {"S": "ORDER-001"},
    "customer_id": {"S": "0001000849"},
    "total_amount": {"N": "199.99"},
    "status": {"S": "pending"},
    "created_at": {"S": "'"$NOW"'"},
    "updated_at": {"S": "'"$NOW"'"}
  }'
```

### 5) Trigger MODIFY event

```bash
NOW2=$(date -u +"%Y-%m-%dT%H:%M:%SZ")

aws dynamodb update-item \
  --table-name "$TABLE_NAME" \
  --key '{"order_id": {"S": "ORDER-001"}}' \
  --update-expression "SET #status = :new_status, updated_at = :time" \
  --expression-attribute-names '{"#status": "status"}' \
  --expression-attribute-values '{
    ":new_status": {"S": "processing"},
    ":time": {"S": "'"$NOW2"'"}
  }'
```

### 6) Trigger REMOVE event

```bash
aws dynamodb delete-item \
  --table-name "$TABLE_NAME" \
  --key '{
    "order_id": {"S": "ORDER-001"}
  }'
```

### 7) Verify mapping health

```bash
aws lambda list-event-source-mappings \
  --function-name "$LAMBDA_NAME" \
  --query 'EventSourceMappings[].{State:State,Source:EventSourceArn,BatchSize:BatchSize}' \
  --output table
```

Expected: `State` is `Enabled` and Terminal B shows processing + SNS publish logs.

## Classic Manual Setup (Without Terraform)

If you prefer fully manual setup, use these commands:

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
```

### 3. Build and create Lambda

```bash
GOOS=linux GOARCH=amd64 go build -o bootstrap main.go
zip deployment.zip bootstrap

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
STREAM_ARN=$(aws dynamodb describe-table --table-name Orders --query 'Table.LatestStreamArn' --output text)

aws lambda create-event-source-mapping \
  --function-name dynamodb-stream-processor \
  --event-source-arn $STREAM_ARN \
  --starting-position LATEST \
  --batch-size 100
```

### After Code Changes (Rebuild + Redeploy)

If you change `main.go` (or any Lambda code), rebuild and redeploy so AWS runs the new binary:

```bash
# From repo root
./validate.sh
./build.sh

# If using Terraform outputs for function name
LAMBDA_NAME=$(cd terraform && terraform output -raw lambda_function_name)

aws lambda update-function-code \
  --function-name "$LAMBDA_NAME" \
  --zip-file fileb://deployment.zip

aws lambda wait function-updated --function-name "$LAMBDA_NAME"
```

Then repeat your DynamoDB write test and watch logs again.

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

Terraform is the source of truth for infrastructure and outputs.

- Infra definition: [terraform/main.tf](terraform/main.tf)
- Provisioning commands: see **Infrastructure Provisioning (Terraform-first)** above
- Runtime variable loading: use `terraform output -raw ...` in **End-to-End Run**

## Quick Q&A (Simple and Practical)

### Q: How do I run everything end-to-end once infra is already deployed?
**A:** Load `TABLE_NAME`, `LAMBDA_NAME`, `TOPIC_ARN` from `terraform output`, start Lambda logs in a second terminal, then run INSERT → MODIFY → REMOVE commands.

### Q: When does Terraform matter in this project?
**A:** Terraform is for creating/updating infrastructure and reading outputs. It is not involved in runtime event flow after deployment.

### Q: I changed `main.go`. Why don’t I see changes in AWS?
**A:** You must rebuild and redeploy Lambda code: run `./validate.sh`, `./build.sh`, then `aws lambda update-function-code`.

### Q: `aws sns list-subscriptions-by-topic` shows no output. Is that an error?
**A:** Usually no. It often means there are currently no subscriptions. Add an email subscription and confirm it from your inbox.

### Q: Why didn’t SMS work even after I subscribed a phone number?
**A:** New/free-plan accounts can have SMS-related service limits or onboarding restrictions. Email subscriber is the safest way to validate this project first.

### Q: Why is this project useful at all?
**A:** It demonstrates a real event-driven backend pattern: one DynamoDB change can trigger multiple independent consumers (notifications, audit, analytics, cache updates) in near real-time.

### Q: What is an audit trail here?
**A:** A history of all data changes (`INSERT`, `MODIFY`, `REMOVE`) with timestamps and old/new values, useful for debugging and compliance.

### Q: What is cache invalidation here?
**A:** When an order changes, a subscriber can clear or refresh cached data so users don’t see stale information.

### Q: What do `terraform init`, `terraform plan`, `terraform apply` mean?
**A:** `init` = prepare Terraform/plugins, `plan` = preview changes, `apply` = execute changes in AWS.

### Q: Does `terraform init/plan/apply` create all infra for this project?
**A:** Yes, in this repo it creates the core stack from `terraform/main.tf` (DynamoDB + stream, SNS, IAM, Lambda, event mapping, logs/alarm). You still need valid AWS creds and deployable Lambda artifact.

### Q: Isn’t Terraform just a shell script with AWS CLI commands?
**A:** Similar goal, different model. Terraform tracks state, shows diffs before changes, and applies safely/idempotently. Shell scripts are imperative and you must handle ordering, retries, and drift yourself.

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
- Processing 50M+ monthly transactions at XYZ Industries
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

## Project Files, Roles, and Sequence

| Seq | File                                 | Role                                                                           | When it is used                                                  |
| --: | ------------------------------------ | ------------------------------------------------------------------------------ | ---------------------------------------------------------------- |
|   1 | `terraform/main.tf`                  | Defines AWS infrastructure (DynamoDB, SNS, IAM, Lambda, event source mapping). | First, during infra provisioning (`terraform apply`).            |
|   2 | `terraform/.terraform.lock.hcl`      | Provider dependency lock file for reproducible Terraform runs.                 | During Terraform init/plan/apply.                                |
|   3 | `terraform/terraform.tfstate`        | Current Terraform state (actual deployed resource mapping).                    | During `terraform output`, `plan`, `apply`, `destroy`.           |
|   4 | `terraform/terraform.tfstate.backup` | Backup of prior Terraform state.                                               | Recovery/debug aid when state changes.                           |
|   5 | `main.go`                            | Lambda application logic (DynamoDB stream parsing + SNS publish).              | Build/deploy runtime code path.                                  |
|   6 | `go.mod`                             | Go module definition and direct dependencies.                                  | During `go build`, dependency resolution.                        |
|   7 | `go.sum`                             | Dependency checksums for reproducible Go builds.                               | During `go build`/module download verification.                  |
|   8 | `validate.sh`                        | Local validation script (compile + Lambda-target build checks).                | Before deploy/code update.                                       |
|   9 | `build.sh`                           | Produces Lambda binary and deployment zip.                                     | Before `aws lambda update-function-code`.                        |
|  10 | `deployment.zip`                     | Built Lambda deployment artifact (generated).                                  | Uploaded to Lambda.                                              |
|  11 | `bootstrap`                          | Lambda executable for custom runtime (generated).                              | Packaged into `deployment.zip`.                                  |
|  12 | `terraform/deployment.zip`           | Copy of deployment artifact for Terraform-managed Lambda resource path.        | Used by Terraform Lambda resource if applying from `terraform/`. |
|  13 | `README.md`                          | Main project documentation (setup, run, operations).                           | Primary reference.                                               |
|  14 | `.env.example`                       | Example environment variables/template.                                        | Local reference for env setup.                                   |
|  15 | `LICENSE`                            | Project license metadata (MIT).                                                | Legal/reference.                                                 |
|  16 | `.gitignore`                         | Git ignore patterns for generated/local files.                                 | Source control hygiene.                                          |
|  17 | `terraform/.terraform/`              | Local Terraform working directory and provider cache (generated).              | Managed automatically by Terraform.                              |

## License

MIT
