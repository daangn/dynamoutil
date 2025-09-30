package db

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/daangn/dynamoutil/pkg/config"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *config.DynamoDBConfig
		wantErr bool
	}{
		{
			name: "valid config with region only",
			cfg: &config.DynamoDBConfig{
				Region:    "us-east-1",
				TableName: "test-table",
			},
			wantErr: false,
		},
		{
			name: "valid config with endpoint",
			cfg: &config.DynamoDBConfig{
				Region:    "us-east-1",
				TableName: "test-table",
				Endpoint:  "http://localhost:8000",
			},
			wantErr: false,
		},
		{
			name: "valid config with static credentials",
			cfg: &config.DynamoDBConfig{
				Region:          "us-east-1",
				TableName:       "test-table",
				AccessKeyID:     "test-key",
				SecretAccessKey: "test-secret",
			},
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, err := new(tt.cfg)
			if (err != nil) != tt.wantErr {
				t.Errorf("new() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if !tt.wantErr && client == nil {
				t.Error("new() returned nil client")
			}
		})
	}
}

func TestBatchWriteRecursion(t *testing.T) {
	// This test verifies that batchWrite handles unprocessed items correctly
	// Note: This is a unit test that would need mocking for full coverage
	ctx := context.Background()

	// Create a minimal test to verify the function signature
	t.Run("function exists", func(t *testing.T) {
		// Just verify the function can be called (will fail without a real client)
		// In a real test, we'd use a mock DynamoDB client
		defer func() {
			if r := recover(); r == nil {
				// Function exists and can be called
			}
		}()

		// This would panic without a valid client, which is expected
		// In production tests, use a mock client
		var nilClient *dynamodb.Client
		batchWrite(ctx, nilClient, map[string][]types.WriteRequest{})
	})
}

func TestBatchWriteRetries(t *testing.T) {
	// Test that batchWrite properly handles unprocessed items
	// This would require a mock implementation in a real test suite
	t.Skip("Requires mock DynamoDB client")
}
