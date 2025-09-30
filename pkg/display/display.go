package display

import (
	"fmt"
	"time"

	"github.com/briandowns/spinner"
	aurora "github.com/logrusorgru/aurora"
)

// Banner displays the application banner
func Banner() {
	banner := `
╔══════════════════════════════════════════════════════════╗
║                                                          ║
║   ____                                 _   _ _           ║
║  |  _ \ _   _ _ __   __ _ _ __ ___   | | | | |_   ___   ║
║  | | | | | | | '_ \ / _' | '_ ' _ \  | | | | __| | | |  ║
║  | |_| | |_| | | | | (_| | | | | | | | |_| | |_  | | |  ║
║  |____/ \__, |_| |_|\__,_|_| |_| |_|  \___/ \__|_|_|_|  ║
║         |___/                                            ║
║                                                          ║
║        🚀 DynamoDB Utilities - Interactive CLI 🚀       ║
║                                                          ║
╚══════════════════════════════════════════════════════════╝
`
	fmt.Println(aurora.Cyan(banner))
}

// Spinner creates and returns a new spinner with the given message
func Spinner(message string) *spinner.Spinner {
	s := spinner.New(spinner.CharSets[14], 100*time.Millisecond)
	s.Suffix = " " + message
	s.Color("cyan")
	s.Start()
	return s
}

// Success prints a success message with a checkmark
func Success(message string) {
	fmt.Printf("%s %s\n", aurora.Green("✓"), aurora.Bold(message))
}

// Error prints an error message with an X
func Error(message string) {
	fmt.Printf("%s %s\n", aurora.Red("✗"), aurora.Bold(message))
}

// Info prints an info message with an info icon
func Info(message string) {
	fmt.Printf("%s %s\n", aurora.Blue("ℹ"), message)
}

// Warning prints a warning message with a warning icon
func Warning(message string) {
	fmt.Printf("%s %s\n", aurora.Yellow("⚠"), message)
}

// Header prints a section header
func Header(message string) {
	fmt.Println()
	fmt.Println(aurora.Bold(aurora.Cyan("═══ " + message + " ═══")))
	fmt.Println()
}

// Summary prints a summary with key-value pairs
func Summary(title string, items map[string]string) {
	fmt.Println()
	fmt.Println(aurora.Bold(aurora.Cyan("═══ " + title + " ═══")))
	for key, value := range items {
		fmt.Printf("  %s: %s\n",
			aurora.Bold(key),
			aurora.BrightBlue(value),
		)
	}
	fmt.Println()
}
