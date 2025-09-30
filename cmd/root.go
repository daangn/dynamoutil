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
	"fmt"
	"os"

	aurora "github.com/logrusorgru/aurora"
	homedir "github.com/mitchellh/go-homedir"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/daangn/dynamoutil/pkg/display"
)

var cfgFile string
var showBanner bool

// rootCmd represents the base command when called without any subcommands
var rootCmd = &cobra.Command{
	Use:   "dynamoutil",
	Short: "🚀 A powerful CLI tool for managing DynamoDB tables",
	Long: `
╔══════════════════════════════════════════════════════════╗
║             DynamoDB Utilities - CLI Tool                ║
╚══════════════════════════════════════════════════════════╝

A comprehensive command-line tool for managing AWS DynamoDB tables.

Features:
  • Copy tables between regions or accounts
  • Dump table data to JSON files
  • Rename attributes across all table items
  • Interactive mode for easy operation
  • Support for both config files and direct CLI arguments

For more information on each command, use:
  dynamoutil [command] --help`,
	PersistentPreRun: func(cmd *cobra.Command, args []string) {
		if showBanner {
			display.Banner()
		}
	},
	Run: func(cmd *cobra.Command, args []string) {
		display.Banner()
		fmt.Println(aurora.Cyan("Available commands:"))
		fmt.Printf("%s - Copy items from origin table to target table\n", aurora.Green("  copy   "))
		fmt.Printf("%s - Dump table items to a JSON file\n", aurora.Green("  dump   "))
		fmt.Printf("%s - Rename attributes in table items\n", aurora.Green("  rename "))
		fmt.Println()
		fmt.Println(aurora.Yellow("Use 'dynamoutil [command] --help' for more information about a command."))
		fmt.Println(aurora.Yellow("Use 'dynamoutil [command] --interactive' for interactive mode."))
		fmt.Println()
		fmt.Println(aurora.Cyan("Examples:"))
		fmt.Println("  dynamoutil copy --interactive")
		fmt.Println("  dynamoutil dump --table users --region us-east-1")
		fmt.Println("  dynamoutil rename --interactive")
		fmt.Println()
	},
}

// Execute ...
func Execute() {
	if err := rootCmd.Execute(); err != nil {
		display.Error(err.Error())
		os.Exit(1)
	}
}

func init() {
	cobra.OnInitialize(initConfig)
	rootCmd.PersistentFlags().StringVarP(&cfgFile, "config", "c", "", "config file (default is $HOME/.dynamoutil.yaml)")
	rootCmd.PersistentFlags().BoolVar(&showBanner, "banner", false, "show banner on command execution")
}

// initConfig reads in config file and ENV variables if set.
func initConfig() {
	if cfgFile != "" {
		viper.SetConfigFile(cfgFile)
	} else {
		home, err := homedir.Dir()
		if err != nil {
			display.Error("Failed to determine home directory: " + err.Error())
			os.Exit(1)
		}

		viper.AddConfigPath(home)
		viper.AddConfigPath(".")
		viper.SetConfigName(".dynamoutil")
	}

	viper.AutomaticEnv()
}
