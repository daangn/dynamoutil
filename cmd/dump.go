package cmd

import (
	"context"

	"github.com/daangn/dynamoutil/pkg/awsutil"
	"github.com/daangn/dynamoutil/pkg/config"
	"github.com/daangn/dynamoutil/pkg/db"
	"github.com/daangn/dynamoutil/pkg/display"
	"github.com/daangn/dynamoutil/pkg/prompt"
	"github.com/rs/zerolog/log"
	"github.com/spf13/cobra"
)

var (
	dumpInteractive bool
	dumpRegion      string
	dumpTable       string
	dumpFilename    string
	dumpFormat      string
)

// dumpCmd represents the dump command
var dumpCmd = &cobra.Command{
	Use:   "dump [service]",
	Short: "Dump items from a DynamoDB table to a file",
	Long: `Dump all items from a DynamoDB table to a local file.

This command supports two modes:
1. Config mode: Use predefined configurations from .dynamoutil.yaml
2. Interactive mode: Use --interactive flag to select table interactively

Supported output formats:
- json: Pretty-printed JSON array
- jsonRaw: One JSON object per line (for large datasets)`,
	Example: `  # Use config file
  dynamoutil dump myservice

  # Interactive mode
  dynamoutil dump --interactive

  # Specify table directly
  dynamoutil dump --table users --region us-east-1 --filename users-backup.json --format json`,
	Args: cobra.RangeArgs(0, 1),
	PreRun: func(cmd *cobra.Command, args []string) {
		if !dumpInteractive && dumpTable == "" {
			config.MustReadCfgFile()
		}
	},
	Run: func(cmd *cobra.Command, args []string) {
		ctx := context.Background()

		// Interactive mode
		if dumpInteractive {
			runInteractiveDump(ctx)
			return
		}

		// Direct table specification
		if dumpTable != "" {
			runDirectDump()
			return
		}

		// Config-based mode
		service := defaultService
		if len(args) == 1 {
			service = args[0]
		}

		for _, cfg := range config.MustBind().Dump {
			if cfg.Service == service {
				if err := db.Dump(cfg); err != nil {
					log.Fatal().Msgf("failed to dump: %s", err)
				}
				return
			}
		}
		display.Error("Service '" + service + "' not found in configuration")
		log.Error().Msgf("'%s' is not a valid service", service)
	},
}

func runInteractiveDump(ctx context.Context) {
	display.Header("Interactive Dump Mode")

	// Get region
	region, err := prompt.Input("AWS Region", "us-east-1")
	if err != nil {
		display.Error("Failed to get region: " + err.Error())
		return
	}

	// Create config and client
	dumpConfig := &config.DynamoDBConfig{
		Region: region,
	}

	display.Info("Connecting to region: " + region)

	// Create DynamoDB client to list tables
	client, err := db.CreateClient(dumpConfig)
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

	// Get filename
	filename, err := prompt.Input("Output Filename", tableName+"-dump.json")
	if err != nil {
		display.Error("Failed to get filename: " + err.Error())
		return
	}

	// Select format
	_, format, err := prompt.Select("Output Format", []string{"json", "jsonRaw"})
	if err != nil {
		display.Error("Failed to get format: " + err.Error())
		return
	}

	// Show summary
	display.Summary("Dump Configuration", map[string]string{
		"Region":   region,
		"Table":    tableName,
		"Filename": filename,
		"Format":   format,
	})

	// Confirm
	if !prompt.Confirm("Proceed with dump operation?") {
		display.Info("Dump operation cancelled")
		return
	}

	// Execute dump
	outputFormat := config.DefaultOutput
	if format == "json" {
		outputFormat = config.OutputJSON
	}

	cfg := &config.DynamoDBDumpConfig{
		Service:  "interactive",
		FileName: filename,
		Output:   outputFormat,
		DynamoDB: config.DynamoDBConfig{
			Region:    region,
			TableName: tableName,
		},
	}

	if err := db.Dump(cfg); err != nil {
		display.Error("Dump failed: " + err.Error())
		log.Fatal().Msgf("failed to dump: %s", err)
	}
}

func runDirectDump() {
	outputFormat := config.DefaultOutput
	if dumpFormat == "json" {
		outputFormat = config.OutputJSON
	}

	cfg := &config.DynamoDBDumpConfig{
		Service:  "direct",
		FileName: dumpFilename,
		Output:   outputFormat,
		DynamoDB: config.DynamoDBConfig{
			Region:    dumpRegion,
			TableName: dumpTable,
		},
	}

	if err := db.Dump(cfg); err != nil {
		display.Error("Dump failed: " + err.Error())
		log.Fatal().Msgf("failed to dump: %s", err)
	}
}

func init() {
	rootCmd.AddCommand(dumpCmd)

	dumpCmd.Flags().BoolVarP(&dumpInteractive, "interactive", "i", false, "Run in interactive mode")
	dumpCmd.Flags().StringVar(&dumpRegion, "region", "us-east-1", "AWS region")
	dumpCmd.Flags().StringVar(&dumpTable, "table", "", "Table name")
	dumpCmd.Flags().StringVarP(&dumpFilename, "filename", "f", "", "Output filename")
	dumpCmd.Flags().StringVar(&dumpFormat, "format", "jsonRaw", "Output format (json or jsonRaw)")
}
