/*
Copyright © 2020 Bien <novemberde1@gmail.com>

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package cmd

import (
	"context"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/daangn/dynamoutil/pkg/awsutil"
	"github.com/daangn/dynamoutil/pkg/config"
	"github.com/daangn/dynamoutil/pkg/db"
	"github.com/daangn/dynamoutil/pkg/display"
	"github.com/daangn/dynamoutil/pkg/prompt"
	"github.com/rs/zerolog/log"
	"github.com/spf13/cobra"
)

const defaultService = "default"

var (
	interactiveMode  bool
	copyOriginRegion string
	copyOriginTable  string
	copyTargetRegion string
	copyTargetTable  string
)

// copyCmd represents the copy command
var copyCmd = &cobra.Command{
	Use:   "copy [service]",
	Short: "Copy items from the origin table to the target table",
	Long: `Copy items from the origin DynamoDB table to the target table using BatchGetItems and BatchWriteItems.

This command supports two modes:
1. Config mode: Use predefined configurations from .dynamoutil.yaml
2. Interactive mode: Use --interactive flag to select tables interactively`,
	Example: `  # Use config file
  dynamoutil copy myservice

  # Interactive mode
  dynamoutil copy --interactive

  # Specify tables directly
  dynamoutil copy --origin-table users --target-table users-backup --origin-region us-east-1 --target-region us-west-2`,
	Args: cobra.RangeArgs(0, 1),
	PreRun: func(cmd *cobra.Command, args []string) {
		if !interactiveMode && copyOriginTable == "" {
			config.MustReadCfgFile()
		}
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx := context.Background()

		// Interactive mode
		if interactiveMode {
			runInteractiveCopy(ctx)
			return
		}

		// Direct table specification
		if copyOriginTable != "" {
			runDirectCopy()
			return
		}

		// Config-based mode
		service := defaultService
		if len(args) == 1 {
			service = args[0]
		}

		for _, cfg := range config.MustBind().Copy {
			if cfg.Service == service {
				if err := db.Copy(cfg); err != nil {
					log.Fatal().Msgf("failed to copy: %s", err)
				}
				return
			}
		}
		display.Error("Service '" + service + "' not found in configuration")
		log.Error().Msgf("'%s' is not a valid service", service)
	},
}

func runInteractiveCopy(ctx context.Context) {
	display.Header("Interactive Copy Mode")

	// Get origin region
	originRegion, err := prompt.Input("Origin AWS Region", "us-east-1")
	if err != nil {
		display.Error("Failed to get origin region: " + err.Error())
		return
	}

	// Create origin config and client
	originConfig := &config.DynamoDBConfig{
		Region: originRegion,
	}

	display.Info("Connecting to origin region: " + originRegion)

	// Create DynamoDB client to list tables
	originClient, err := db.CreateClient(originConfig)
	if err != nil {
		display.Warning("Could not connect to DynamoDB: " + err.Error())
		display.Info("You can still enter table name manually")
	}

	// Select origin table (with listing if client available)
	var originTable string
	if originClient != nil {
		originTable, err = awsutil.SelectTable(ctx, originClient, "Select Origin Table")
		if err != nil {
			display.Error("Failed to select origin table: " + err.Error())
			return
		}
	} else {
		originTable, err = prompt.Input("Origin Table Name", "")
		if err != nil {
			display.Error("Failed to get origin table: " + err.Error())
			return
		}
	}

	// Get target region
	targetRegion, err := prompt.Input("Target AWS Region", originRegion)
	if err != nil {
		display.Error("Failed to get target region: " + err.Error())
		return
	}

	// Create target config and client
	targetConfig := &config.DynamoDBConfig{
		Region: targetRegion,
	}

	// Select target table (with listing if in same region or create new client)
	var targetTable string
	var targetClient *dynamodb.Client

	if targetRegion == originRegion && originClient != nil {
		targetClient = originClient
	} else {
		display.Info("Connecting to target region: " + targetRegion)
		targetClient, err = db.CreateClient(targetConfig)
		if err != nil {
			display.Warning("Could not connect to target DynamoDB: " + err.Error())
		}
	}

	if targetClient != nil {
		targetTable, err = awsutil.SelectTable(ctx, targetClient, "Select Target Table")
		if err != nil {
			display.Error("Failed to select target table: " + err.Error())
			return
		}
	} else {
		targetTable, err = prompt.Input("Target Table Name", originTable+"-copy")
		if err != nil {
			display.Error("Failed to get target table: " + err.Error())
			return
		}
	}

	// Show summary
	display.Summary("Copy Configuration", map[string]string{
		"Origin Region": originRegion,
		"Origin Table":  originTable,
		"Target Region": targetRegion,
		"Target Table":  targetTable,
	})

	// Confirm
	if !prompt.Confirm("Proceed with copy operation?") {
		display.Info("Copy operation cancelled")
		return
	}

	// Execute copy
	originConfig.TableName = originTable
	targetConfig.TableName = targetTable

	cfg := &config.DynamoDBCopyConfig{
		Service: "interactive",
		Origin:  originConfig,
		Target:  targetConfig,
	}

	// Check if target table exists, if not prompt for billing configuration
	billingCfg, err := promptForBillingConfigIfNeeded(ctx, targetClient, targetTable, targetRegion)
	if err != nil {
		display.Error("Failed to configure billing: " + err.Error())
		return
	}
	cfg.BillingConfig = billingCfg

	if err := db.Copy(cfg); err != nil {
		display.Error("Copy failed: " + err.Error())
		log.Fatal().Msgf("failed to copy: %s", err)
	}
}

// promptForBillingConfigIfNeeded checks if target table exists and prompts for billing config if not
func promptForBillingConfigIfNeeded(ctx context.Context, client *dynamodb.Client, tableName, region string) (*config.TableBillingConfig, error) {
	if client == nil {
		display.Warning("Cannot check if target table exists - no client available")
		return nil, nil
	}

	// Check if target table exists
	_, err := client.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: &tableName,
	})

	if err == nil {
		// Table exists, no billing config needed
		return nil, nil
	}

	// Check if error is "table not found"
	if !strings.Contains(err.Error(), "ResourceNotFoundException") {
		return nil, fmt.Errorf("failed to describe target table: %w", err)
	}

	// Table doesn't exist, prompt for billing configuration
	display.Warning(fmt.Sprintf("Target table '%s' does not exist in region '%s'", tableName, region))

	if !prompt.Confirm("Do you want to create the target table?") {
		return nil, fmt.Errorf("target table does not exist and user declined to create it")
	}

	// Prompt for billing mode
	display.Info("Select billing mode for the new target table:")
	_, billingChoice, err := prompt.Select("Billing Mode", []string{"ON_DEMAND (Pay per request)", "PROVISIONED (Specify RCU/WCU)"})
	if err != nil {
		return nil, fmt.Errorf("failed to select billing mode: %w", err)
	}

	cfg := &config.TableBillingConfig{}

	if strings.HasPrefix(billingChoice, "ON_DEMAND") {
		cfg.BillingMode = "ON_DEMAND"
		display.Success("Using ON_DEMAND billing mode")
	} else {
		cfg.BillingMode = "PROVISIONED"

		// Prompt for RCU with validation
		minCap := 1
		rcu, err := prompt.InputInt("Read Capacity Units (RCU)", 5, &minCap, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to get RCU: %w", err)
		}
		rcu64 := int64(rcu)
		cfg.ReadCapacityUnits = &rcu64

		// Prompt for WCU with validation
		wcu, err := prompt.InputInt("Write Capacity Units (WCU)", 5, &minCap, nil)
		if err != nil {
			return nil, fmt.Errorf("failed to get WCU: %w", err)
		}
		wcu64 := int64(wcu)
		cfg.WriteCapacityUnits = &wcu64

		display.Success(fmt.Sprintf("Using PROVISIONED mode with RCU=%d, WCU=%d", rcu, wcu))
	}

	return cfg, nil
}

func runDirectCopy() {
	originConfig := &config.DynamoDBConfig{
		Region:    copyOriginRegion,
		TableName: copyOriginTable,
	}
	targetConfig := &config.DynamoDBConfig{
		Region:    copyTargetRegion,
		TableName: copyTargetTable,
	}

	cfg := &config.DynamoDBCopyConfig{
		Service: "direct",
		Origin:  originConfig,
		Target:  targetConfig,
	}

	if err := db.Copy(cfg); err != nil {
		display.Error("Copy failed: " + err.Error())
		log.Fatal().Msgf("failed to copy: %s", err)
	}
}

func init() {
	rootCmd.AddCommand(copyCmd)

	copyCmd.Flags().BoolVarP(&interactiveMode, "interactive", "i", false, "Run in interactive mode")
	copyCmd.Flags().StringVar(&copyOriginRegion, "origin-region", "us-east-1", "Origin AWS region")
	copyCmd.Flags().StringVar(&copyOriginTable, "origin-table", "", "Origin table name")
	copyCmd.Flags().StringVar(&copyTargetRegion, "target-region", "", "Target AWS region (defaults to origin region)")
	copyCmd.Flags().StringVar(&copyTargetTable, "target-table", "", "Target table name")
}
