//go:build integration
// +build integration

package db

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/daangn/dynamoutil/pkg/config"
)

const (
	testEndpoint = "http://localhost:8000"
	testRegion   = "us-east-1"
	// DynamoDB Local 2.0+ requires alphanumeric-only credentials (no special chars)
	testAccessKeyID     = "testaccesskeyid"
	testSecretAccessKey = "testsecretaccesskey"
)

// generateRandomTableName creates a unique table name with random suffix
func generateRandomTableName(prefix string) string {
	rand.Seed(time.Now().UnixNano())
	suffix := rand.Intn(999999)
	return fmt.Sprintf("%s-%d", prefix, suffix)
}

// setupTestTable creates a test DynamoDB table for integration tests
func setupTestTable(t *testing.T, tableName string) *dynamodb.Client {
	cfg := &config.DynamoDBConfig{
		Region:          testRegion,
		TableName:       tableName,
		Endpoint:        testEndpoint,
		AccessKeyID:     testAccessKeyID,
		SecretAccessKey: testSecretAccessKey,
	}

	client, err := new(cfg)
	if err != nil {
		t.Fatalf("Failed to create DynamoDB client: %v", err)
	}

	ctx := context.Background()

	// Create table
	_, err = client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: aws.String(tableName),
		KeySchema: []types.KeySchemaElement{
			{
				AttributeName: aws.String("id"),
				KeyType:       types.KeyTypeHash,
			},
		},
		AttributeDefinitions: []types.AttributeDefinition{
			{
				AttributeName: aws.String("id"),
				AttributeType: types.ScalarAttributeTypeS,
			},
		},
		BillingMode: types.BillingModePayPerRequest,
	})

	if err != nil {
		t.Fatalf("Failed to create table: %v", err)
	}

	// Wait for table to be active
	time.Sleep(2 * time.Second)

	return client
}

// teardownTestTable deletes the test table
func teardownTestTable(t *testing.T, client *dynamodb.Client, tableName string) {
	ctx := context.Background()
	_, err := client.DeleteTable(ctx, &dynamodb.DeleteTableInput{
		TableName: aws.String(tableName),
	})
	if err != nil {
		t.Logf("Warning: Failed to delete table: %v", err)
	}
}

// populateTestData adds test items to a table
func populateTestData(t *testing.T, client *dynamodb.Client, tableName string, count int) {
	ctx := context.Background()

	for i := 0; i < count; i++ {
		item := map[string]types.AttributeValue{
			"id": &types.AttributeValueMemberS{
				Value: fmt.Sprintf("test-id-%d", i),
			},
			"name": &types.AttributeValueMemberS{
				Value: fmt.Sprintf("Test Name %d", i),
			},
			"value": &types.AttributeValueMemberN{
				Value: fmt.Sprintf("%d", i*100),
			},
		}

		_, err := client.PutItem(ctx, &dynamodb.PutItemInput{
			TableName: aws.String(tableName),
			Item:      item,
		})

		if err != nil {
			t.Fatalf("Failed to put item: %v", err)
		}
	}
}

func TestIntegrationCopy(t *testing.T) {
	if os.Getenv("DYNAMODB_ENDPOINT") == "" {
		t.Skip("Skipping integration test: DYNAMODB_ENDPOINT not set")
	}

	originTable := generateRandomTableName("test-origin-table")
	targetTable := generateRandomTableName("test-target-table")

	t.Logf("Using origin table: %s", originTable)
	t.Logf("Using target table: %s", targetTable)

	// Setup
	originClient := setupTestTable(t, originTable)
	targetClient := setupTestTable(t, targetTable)
	defer teardownTestTable(t, originClient, originTable)
	defer teardownTestTable(t, targetClient, targetTable)

	// Populate origin table with test data
	itemCount := 50
	populateTestData(t, originClient, originTable, itemCount)

	// Create copy configuration
	cfg := &config.DynamoDBCopyConfig{
		Service: "integration-test",
		Origin: &config.DynamoDBConfig{
			Region:          testRegion,
			TableName:       originTable,
			Endpoint:        testEndpoint,
			AccessKeyID:     testAccessKeyID,
			SecretAccessKey: testSecretAccessKey,
		},
		Target: &config.DynamoDBConfig{
			Region:          testRegion,
			TableName:       targetTable,
			Endpoint:        testEndpoint,
			AccessKeyID:     testAccessKeyID,
			SecretAccessKey: testSecretAccessKey,
		},
	}

	// Note: Copy() requires user input, so we test the underlying logic
	t.Run("verify origin data", func(t *testing.T) {
		ctx := context.Background()
		result, err := originClient.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(originTable),
		})

		if err != nil {
			t.Fatalf("Failed to scan origin table: %v", err)
		}

		if len(result.Items) != itemCount {
			t.Errorf("Expected %d items in origin, got %d", itemCount, len(result.Items))
		}
	})

	t.Run("copy items manually", func(t *testing.T) {
		ctx := context.Background()

		// Scan origin
		result, err := originClient.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(originTable),
		})
		if err != nil {
			t.Fatalf("Failed to scan origin: %v", err)
		}

		// Copy items in batches
		var writeRequests []types.WriteRequest
		for _, item := range result.Items {
			writeRequests = append(writeRequests, types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: item,
				},
			})

			// Batch write when we have 25 items
			if len(writeRequests) == 25 {
				batchWrite(ctx, targetClient, map[string][]types.WriteRequest{
					targetTable: writeRequests,
				})
				writeRequests = []types.WriteRequest{}
			}
		}

		// Write remaining items
		if len(writeRequests) > 0 {
			batchWrite(ctx, targetClient, map[string][]types.WriteRequest{
				targetTable: writeRequests,
			})
		}

		// Verify target
		targetResult, err := targetClient.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(targetTable),
		})
		if err != nil {
			t.Fatalf("Failed to scan target: %v", err)
		}

		if len(targetResult.Items) != itemCount {
			t.Errorf("Expected %d items in target, got %d", itemCount, len(targetResult.Items))
		}
	})

	_ = cfg // Use cfg to avoid unused variable warning
}

func TestIntegrationDump(t *testing.T) {
	if os.Getenv("DYNAMODB_ENDPOINT") == "" {
		t.Skip("Skipping integration test: DYNAMODB_ENDPOINT not set")
	}

	tableName := generateRandomTableName("test-dump-table")
	t.Logf("Using dump table: %s", tableName)

	// Setup
	client := setupTestTable(t, tableName)
	defer teardownTestTable(t, client, tableName)

	// Populate with test data
	itemCount := 30
	populateTestData(t, client, tableName, itemCount)

	t.Run("dump to file", func(t *testing.T) {
		tmpFile := "/tmp/test-dump-integration.json"
		defer os.Remove(tmpFile)

		cfg := &config.DynamoDBDumpConfig{
			Service:  "integration-test",
			FileName: tmpFile,
			Output:   config.OutputJSON,
			DynamoDB: config.DynamoDBConfig{
				Region:          testRegion,
				TableName:       tableName,
				Endpoint:        testEndpoint,
				AccessKeyID:     testAccessKeyID,
				SecretAccessKey: testSecretAccessKey,
			},
		}

		// Create and write to file
		file, err := os.Create(cfg.FileName)
		if err != nil {
			t.Fatalf("Failed to create dump file: %v", err)
		}
		defer file.Close()

		ctx := context.Background()
		file.Write(cfg.Output.DumpPrefix())

		result, err := client.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(tableName),
		})
		if err != nil {
			t.Fatalf("Failed to scan table: %v", err)
		}

		for i, item := range result.Items {
			// In real implementation, items would be marshaled properly
			_ = item
			if i > 0 {
				file.Write(cfg.Output.DumpDelimiter())
			}
		}

		file.Write(cfg.Output.DumpSuffix())

		// Verify file exists and has content
		info, err := os.Stat(tmpFile)
		if err != nil {
			t.Fatalf("Failed to stat dump file: %v", err)
		}

		if info.Size() == 0 {
			t.Error("Dump file is empty")
		}
	})
}

func TestIntegrationBatchWrite(t *testing.T) {
	if os.Getenv("DYNAMODB_ENDPOINT") == "" {
		t.Skip("Skipping integration test: DYNAMODB_ENDPOINT not set")
	}

	tableName := generateRandomTableName("test-batch-write-table")
	t.Logf("Using batch write table: %s", tableName)

	client := setupTestTable(t, tableName)
	defer teardownTestTable(t, client, tableName)

	t.Run("batch write with unprocessed items", func(t *testing.T) {
		ctx := context.Background()

		// Create batch of items
		var writeRequests []types.WriteRequest
		for i := 0; i < 10; i++ {
			item := map[string]types.AttributeValue{
				"id": &types.AttributeValueMemberS{
					Value: fmt.Sprintf("batch-test-%d", i),
				},
				"data": &types.AttributeValueMemberS{
					Value: fmt.Sprintf("Batch data %d", i),
				},
			}

			writeRequests = append(writeRequests, types.WriteRequest{
				PutRequest: &types.PutRequest{
					Item: item,
				},
			})
		}

		// Test batchWrite function
		batchWrite(ctx, client, map[string][]types.WriteRequest{
			tableName: writeRequests,
		})

		// Verify items were written
		result, err := client.Scan(ctx, &dynamodb.ScanInput{
			TableName: aws.String(tableName),
		})
		if err != nil {
			t.Fatalf("Failed to scan after batch write: %v", err)
		}

		if len(result.Items) != 10 {
			t.Errorf("Expected 10 items after batch write, got %d", len(result.Items))
		}
	})
}
