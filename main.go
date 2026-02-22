package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"strconv"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/sns"
	"github.com/aws/aws-sdk-go-v2/service/sns/types"
)

// Order represents a business entity stored in DynamoDB
type Order struct {
	OrderID     string  `dynamodbav:"order_id" json:"order_id"`
	CustomerID  string  `dynamodbav:"customer_id" json:"customer_id"`
	TotalAmount float64 `dynamodbav:"total_amount" json:"total_amount"`
	Status      string  `dynamodbav:"status" json:"status"`
	CreatedAt   string  `dynamodbav:"created_at" json:"created_at"`
	UpdatedAt   string  `dynamodbav:"updated_at" json:"updated_at"`
}

// ChangeEvent represents a processed DynamoDB change
type ChangeEvent struct {
	EventName string      `json:"event_name"`
	OrderID   string      `json:"order_id"`
	OldStatus string      `json:"old_status,omitempty"`
	NewStatus string      `json:"new_status,omitempty"`
	OldImage  interface{} `json:"old_image,omitempty"`
	NewImage  interface{} `json:"new_image,omitempty"`
	EventTime string      `json:"event_time"`
}

type StreamProcessor struct {
	snsClient *sns.Client
	topicArn  string
}

func NewStreamProcessor(ctx context.Context) (*StreamProcessor, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, fmt.Errorf("unable to load SDK config: %w", err)
	}

	topicArn := os.Getenv("SNS_TOPIC_ARN")
	if topicArn == "" {
		return nil, fmt.Errorf("SNS_TOPIC_ARN environment variable is required")
	}

	return &StreamProcessor{
		snsClient: sns.NewFromConfig(cfg),
		topicArn:  topicArn,
	}, nil
}

// HandleRequest processes DynamoDB Stream events
func (sp *StreamProcessor) HandleRequest(ctx context.Context, event events.DynamoDBEvent) error {
	log.Printf("📥 Processing %d DynamoDB stream records", len(event.Records))

	for _, record := range event.Records {
		if err := sp.processRecord(ctx, record); err != nil {
			log.Printf("❌ Error processing record %s: %v", record.EventID, err)
			// Continue processing other records even if one fails
			continue
		}
	}

	log.Printf("✅ Successfully processed %d records", len(event.Records))
	return nil
}

// processRecord handles a single DynamoDB stream record
func (sp *StreamProcessor) processRecord(ctx context.Context, record events.DynamoDBEventRecord) error {
	log.Printf("⚙️  Processing %s event for key: %v", record.EventName, record.Change.Keys)

	changeEvent := ChangeEvent{
		EventName: record.EventName,
		EventTime: record.Change.ApproximateCreationDateTime.Format("2006-01-02T15:04:05Z07:00"),
	}

	// Parse old and new images based on event type
	switch record.EventName {
	case "INSERT":
		newOrder, err := sp.unmarshalOrder(record.Change.NewImage)
		if err != nil {
			return fmt.Errorf("failed to unmarshal new image: %w", err)
		}
		changeEvent.OrderID = newOrder.OrderID
		changeEvent.NewStatus = newOrder.Status
		changeEvent.NewImage = newOrder

		log.Printf("📝 INSERT: New order %s with status %s", newOrder.OrderID, newOrder.Status)

	case "MODIFY":
		oldOrder, err := sp.unmarshalOrder(record.Change.OldImage)
		if err != nil {
			return fmt.Errorf("failed to unmarshal old image: %w", err)
		}

		newOrder, err := sp.unmarshalOrder(record.Change.NewImage)
		if err != nil {
			return fmt.Errorf("failed to unmarshal new image: %w", err)
		}

		changeEvent.OrderID = newOrder.OrderID
		changeEvent.OldStatus = oldOrder.Status
		changeEvent.NewStatus = newOrder.Status
		changeEvent.NewImage = newOrder

		log.Printf("🔄 MODIFY: Order %s status changed from %s to %s",
			newOrder.OrderID, oldOrder.Status, newOrder.Status)

	case "REMOVE":
		oldOrder, err := sp.unmarshalOrder(record.Change.OldImage)
		if err != nil {
			return fmt.Errorf("failed to unmarshal old image: %w", err)
		}
		changeEvent.OrderID = oldOrder.OrderID
		changeEvent.OldStatus = oldOrder.Status
		changeEvent.OldImage = oldOrder

		log.Printf("🗑️  REMOVE: Order %s deleted", oldOrder.OrderID)
	}

	// Publish event to SNS for fan-out to multiple consumers
	if err := sp.publishToSNS(ctx, changeEvent); err != nil {
		return fmt.Errorf("failed to publish to SNS: %w", err)
	}

	return nil
}

// unmarshalOrder converts DynamoDB attribute values to Order struct
func (sp *StreamProcessor) unmarshalOrder(image map[string]events.DynamoDBAttributeValue) (*Order, error) {
	// Convert events.DynamoDBAttributeValue to a format we can unmarshal
	dynamoMap := make(map[string]interface{})
	for k, v := range image {
		dynamoMap[k] = convertAttributeValue(v)
	}

	// Marshal to JSON and back to get proper format
	jsonBytes, err := json.Marshal(dynamoMap)
	if err != nil {
		return nil, err
	}

	var order Order
	if err := json.Unmarshal(jsonBytes, &order); err != nil {
		return nil, err
	}

	return &order, nil
}

// convertAttributeValue extracts the actual value from DynamoDBAttributeValue
func convertAttributeValue(attr events.DynamoDBAttributeValue) interface{} {
	switch attr.DataType() {
	case events.DataTypeString:
		return attr.String()
	case events.DataTypeNumber:
		num := attr.Number()
		if parsed, err := strconv.ParseFloat(num, 64); err == nil {
			return parsed
		}
		return num
	case events.DataTypeBoolean:
		return attr.Boolean()
	case events.DataTypeNull:
		return nil
	case events.DataTypeList:
		list := attr.List()
		result := make([]interface{}, len(list))
		for i, item := range list {
			result[i] = convertAttributeValue(item)
		}
		return result
	case events.DataTypeMap:
		m := attr.Map()
		result := make(map[string]interface{})
		for k, v := range m {
			result[k] = convertAttributeValue(v)
		}
		return result
	default:
		return nil
	}
}

// publishToSNS sends the change event to SNS topic
func (sp *StreamProcessor) publishToSNS(ctx context.Context, changeEvent ChangeEvent) error {
	messageJSON, err := json.Marshal(changeEvent)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	input := &sns.PublishInput{
		TopicArn: aws.String(sp.topicArn),
		Message:  aws.String(string(messageJSON)),
		MessageAttributes: map[string]types.MessageAttributeValue{
			"event_type": {
				DataType:    aws.String("String"),
				StringValue: aws.String(changeEvent.EventName),
			},
			"order_id": {
				DataType:    aws.String("String"),
				StringValue: aws.String(changeEvent.OrderID),
			},
		},
	}

	output, err := sp.snsClient.Publish(ctx, input)
	if err != nil {
		return fmt.Errorf("SNS publish failed: %w", err)
	}

	log.Printf("📤 Published to SNS: MessageId=%s", *output.MessageId)
	return nil
}

func main() {
	ctx := context.Background()
	processor, err := NewStreamProcessor(ctx)
	if err != nil {
		log.Fatal(err)
	}

	// Start Lambda handler
	lambda.Start(processor.HandleRequest)
}
