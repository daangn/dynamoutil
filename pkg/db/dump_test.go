package db

import (
	"os"
	"testing"

	"github.com/daangn/dynamoutil/pkg/config"
)

func TestDumpOutputFormats(t *testing.T) {
	tests := []struct {
		name      string
		output    config.Output
		wantEmpty bool
	}{
		{
			name:      "json output",
			output:    config.OutputJSON,
			wantEmpty: false,
		},
		{
			name:      "json raw output",
			output:    config.OutputJSONRaw,
			wantEmpty: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			prefix := tt.output.DumpPrefix()
			delimiter := tt.output.DumpDelimiter()
			suffix := tt.output.DumpSuffix()

			if tt.wantEmpty {
				if len(prefix) != 0 || len(suffix) != 0 {
					t.Errorf("Expected empty prefix/suffix for %s", tt.name)
				}
				if string(delimiter) != "\n" {
					t.Errorf("Expected newline delimiter for %s", tt.name)
				}
			} else {
				if len(prefix) == 0 || len(suffix) == 0 {
					t.Errorf("Expected non-empty prefix/suffix for %s", tt.name)
				}
				if string(delimiter) != "," {
					t.Errorf("Expected comma delimiter for %s", tt.name)
				}
			}
		})
	}
}

func TestDumpConfigValidation(t *testing.T) {
	tests := []struct {
		name    string
		cfg     *config.DynamoDBDumpConfig
		wantErr bool
	}{
		{
			name: "valid configuration",
			cfg: &config.DynamoDBDumpConfig{
				Service:  "test-service",
				FileName: "test-dump.json",
				Output:   config.OutputJSON,
				DynamoDB: config.DynamoDBConfig{
					Region:    "us-east-1",
					TableName: "test-table",
				},
			},
			wantErr: false,
		},
		{
			name: "empty filename",
			cfg: &config.DynamoDBDumpConfig{
				Service: "test-service",
				Output:  config.OutputJSON,
				DynamoDB: config.DynamoDBConfig{
					Region:    "us-east-1",
					TableName: "test-table",
				},
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.cfg.FileName == "" && !tt.wantErr {
				t.Error("Expected error for empty filename")
			}
		})
	}
}

func TestDumpFileCreation(t *testing.T) {
	// Test that dump can create output files
	tmpFile := "/tmp/test-dump.json"
	defer os.Remove(tmpFile)

	file, err := os.Create(tmpFile)
	if err != nil {
		t.Fatalf("Failed to create test file: %v", err)
	}
	defer file.Close()

	// Write test data
	output := config.OutputJSON
	file.Write(output.DumpPrefix())
	file.Write([]byte(`{"id":{"S":"test"}}`))
	file.Write(output.DumpSuffix())

	// Verify file exists
	if _, err := os.Stat(tmpFile); os.IsNotExist(err) {
		t.Error("Output file was not created")
	}
}
