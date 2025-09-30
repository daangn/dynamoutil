package awsutil

import (
	"context"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/daangn/dynamoutil/pkg/display"
	"github.com/daangn/dynamoutil/pkg/prompt"
	aurora "github.com/logrusorgru/aurora"
)

// ListTables fetches and returns a list of DynamoDB table names
func ListTables(ctx context.Context, client *dynamodb.Client) ([]string, error) {
	s := display.Spinner("Fetching DynamoDB tables...")
	defer s.Stop()

	var tables []string
	var lastEvaluatedTableName *string

	for {
		input := &dynamodb.ListTablesInput{
			ExclusiveStartTableName: lastEvaluatedTableName,
		}

		result, err := client.ListTables(ctx, input)
		if err != nil {
			return nil, fmt.Errorf("failed to list tables: %w", err)
		}

		tables = append(tables, result.TableNames...)

		if result.LastEvaluatedTableName == nil {
			break
		}
		lastEvaluatedTableName = result.LastEvaluatedTableName
	}

	return tables, nil
}

// SelectTable prompts the user to select a DynamoDB table from available tables
func SelectTable(ctx context.Context, client *dynamodb.Client, label string) (string, error) {
	tables, err := ListTables(ctx, client)
	if err != nil {
		return "", err
	}

	if len(tables) == 0 {
		return "", fmt.Errorf("no tables found")
	}

	// Add option to enter custom table name
	tables = append(tables, aurora.Yellow("→ Enter custom table name").String())

	_, selected, err := prompt.Select(label, tables)
	if err != nil {
		return "", err
	}

	// If user selected custom input option
	if selected == aurora.Yellow("→ Enter custom table name").String() {
		return prompt.Input("Enter table name", "")
	}

	return selected, nil
}
