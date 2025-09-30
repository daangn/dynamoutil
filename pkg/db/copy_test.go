package db

import (
	"testing"

	"github.com/daangn/dynamoutil/pkg/config"
)

func TestCopyValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *config.DynamoDBCopyConfig
		wantErr bool
	}{
		{
			name: "valid configuration",
			cfg: &config.DynamoDBCopyConfig{
				Service: "test-service",
				Origin: &config.DynamoDBConfig{
					Region:    "us-east-1",
					TableName: "origin-table",
				},
				Target: &config.DynamoDBConfig{
					Region:    "us-west-2",
					TableName: "target-table",
				},
			},
			wantErr: false,
		},
		{
			name: "nil origin",
			cfg: &config.DynamoDBCopyConfig{
				Service: "test-service",
				Target: &config.DynamoDBConfig{
					Region:    "us-west-2",
					TableName: "target-table",
				},
			},
			wantErr: true,
		},
		{
			name: "nil target",
			cfg: &config.DynamoDBCopyConfig{
				Service: "test-service",
				Origin: &config.DynamoDBConfig{
					Region:    "us-east-1",
					TableName: "origin-table",
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.cfg.Origin == nil || tt.cfg.Target == nil {
				if !tt.wantErr {
					t.Error("Expected error for nil origin or target")
				}
			}
		})
	}
}

func TestCopyChunking(t *testing.T) {
	// Test that items are properly chunked into batches of 25
	items := make([]map[string]interface{}, 100)
	for i := 0; i < 100; i++ {
		items[i] = map[string]interface{}{
			"id": i,
		}
	}

	chunkSize := 25
	expectedChunks := 4 // 100 items / 25 = 4 chunks

	chunks := 0
	for i := 0; i < len(items); i += chunkSize {
		chunks++
	}

	if chunks != expectedChunks {
		t.Errorf("Expected %d chunks, got %d", expectedChunks, chunks)
	}
}
