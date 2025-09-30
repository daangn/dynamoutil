package cmd

import (
	"context"
	"fmt"
	"strings"

	"github.com/daangn/dynamoutil/pkg/awsutil"
	"github.com/daangn/dynamoutil/pkg/config"
	"github.com/daangn/dynamoutil/pkg/db"
	"github.com/daangn/dynamoutil/pkg/display"
	"github.com/daangn/dynamoutil/pkg/prompt"
	"github.com/rs/zerolog/log"
	"github.com/spf13/cobra"
)

var (
	renameInteractive bool
	renameRegion      string
	renameTable       string
	renameAttributes  []string
)

// renameCmd represents the rename command
var renameCmd = &cobra.Command{
	Use:   "rename [service]",
	Short: "Rename attributes in DynamoDB table items",
	Long: `Rename attributes in all items of a DynamoDB table.

This command supports two modes:
1. Config mode: Use predefined configurations from .dynamoutil.yaml
2. Interactive mode: Use --interactive flag to define rename mappings interactively

Attributes are specified as "before:after" pairs.`,
	Example: `  # Use config file
  dynamoutil rename myservice

  # Interactive mode
  dynamoutil rename --interactive

  # Specify directly
  dynamoutil rename --table users --region us-east-1 --attributes old_name:new_name,user_id:userId`,
	Args: cobra.RangeArgs(0, 1),
	PreRun: func(cmd *cobra.Command, args []string) {
		if !renameInteractive && renameTable == "" {
			config.MustReadCfgFile()
		}
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx := context.Background()

		// Interactive mode
		if renameInteractive {
			runInteractiveRename(ctx)
			return
		}

		// Direct specification
		if renameTable != "" {
			runDirectRename()
			return
		}

		// Config-based mode
		service := defaultService
		if len(args) == 1 {
			service = args[0]
		}

		for _, cfg := range config.MustBind().Rename {
			if cfg.Service == service {
				if err := db.Rename(cfg); err != nil {
					log.Fatal().Msgf("failed to rename attributes: %s", err)
				}
				return
			}
		}
		display.Error("Service '" + service + "' not found in configuration")
		log.Error().Msgf("'%s' is not a valid service", service)
	},
}

func runInteractiveRename(ctx context.Context) {
	display.Header("Interactive Rename Mode")

	// Get region
	region, err := prompt.Input("AWS Region", "us-east-1")
	if err != nil {
		display.Error("Failed to get region: " + err.Error())
		return
	}

	// Create config and client
	renameConfig := &config.DynamoDBConfig{
		Region: region,
	}

	display.Info("Connecting to region: " + region)

	// Create DynamoDB client to list tables
	client, err := db.CreateClient(renameConfig)
	if err != nil {
		display.Warning("Could not connect to DynamoDB: " + err.Error())
		display.Info("You can still enter table name manually")
	}

	// Select table (with listing if client available)
	var tableName string
	if client != nil {
		tableName, err = awsutil.SelectTable(ctx, client, "Select Table")
		if err != nil {
			display.Error("Failed to select table: " + err.Error())
			return
		}
	} else {
		tableName, err = prompt.Input("Table Name", "")
		if err != nil {
			display.Error("Failed to get table name: " + err.Error())
			return
		}
	}

	display.Info("Enter attribute rename mappings (one per line, format: old_name:new_name)")
	display.Info("Press Enter with empty input to finish")

	var renames []config.RenameAttribute
	for {
		mapping, err := prompt.Input("Rename mapping (or empty to finish)", "")
		if err != nil || mapping == "" {
			break
		}

		parts := strings.Split(mapping, ":")
		if len(parts) != 2 {
			display.Warning("Invalid format. Use: old_name:new_name")
			continue
		}

		renames = append(renames, config.RenameAttribute{
			Before: strings.TrimSpace(parts[0]),
			After:  strings.TrimSpace(parts[1]),
		})
		display.Success("Added: " + parts[0] + " → " + parts[1])
	}

	if len(renames) == 0 {
		display.Warning("No rename mappings provided")
		return
	}

	// Show summary
	summaryMap := map[string]string{
		"Region": region,
		"Table":  tableName,
	}
	for i, r := range renames {
		summaryMap[fmt.Sprintf("Rename %d", i+1)] = r.Before + " → " + r.After
	}
	display.Summary("Rename Configuration", summaryMap)

	// Confirm
	if !prompt.Confirm("Proceed with rename operation?") {
		display.Info("Rename operation cancelled")
		return
	}

	// Execute rename
	cfg := &config.DynamoDBRenameConfig{
		Service: "interactive",
		Target: &config.DynamoDBConfig{
			Region:    region,
			TableName: tableName,
		},
		Rename: renames,
	}

	if err := db.Rename(cfg); err != nil {
		display.Error("Rename failed: " + err.Error())
		log.Fatal().Msgf("failed to rename: %s", err)
	}
}

func runDirectRename() {
	var renames []config.RenameAttribute

	for _, attr := range renameAttributes {
		parts := strings.Split(attr, ":")
		if len(parts) != 2 {
			display.Error("Invalid attribute format: " + attr + " (expected: old:new)")
			return
		}
		renames = append(renames, config.RenameAttribute{
			Before: strings.TrimSpace(parts[0]),
			After:  strings.TrimSpace(parts[1]),
		})
	}

	cfg := &config.DynamoDBRenameConfig{
		Service: "direct",
		Target: &config.DynamoDBConfig{
			Region:    renameRegion,
			TableName: renameTable,
		},
		Rename: renames,
	}

	if err := db.Rename(cfg); err != nil {
		display.Error("Rename failed: " + err.Error())
		log.Fatal().Msgf("failed to rename: %s", err)
	}
}

func init() {
	rootCmd.AddCommand(renameCmd)

	renameCmd.Flags().BoolVarP(&renameInteractive, "interactive", "i", false, "Run in interactive mode")
	renameCmd.Flags().StringVar(&renameRegion, "region", "us-east-1", "AWS region")
	renameCmd.Flags().StringVar(&renameTable, "table", "", "Table name")
	renameCmd.Flags().StringSliceVarP(&renameAttributes, "attributes", "a", []string{}, "Attribute mappings (old:new,old2:new2)")
}
