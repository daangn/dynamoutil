package prompt

import (
	"fmt"
	"strings"

	aurora "github.com/logrusorgru/aurora"
	"github.com/manifoldco/promptui"
)

// Confirm prompts the user for yes/no confirmation with a colorful interface
func Confirm(message string) bool {
	// Add helpful hint about default
	templates := &promptui.PromptTemplates{
		Prompt:  "{{ . }} ",
		Valid:   "{{ . | green }} ",
		Invalid: "{{ . | red }} ",
		Success: "{{ . | bold }} ",
	}

	prompt := promptui.Prompt{
		Label:     aurora.Sprintf("%s %s", aurora.Bold(aurora.Cyan(message)), aurora.Gray(12, "[Y/n]")),
		IsConfirm: true,
		Templates: templates,
	}

	result, err := prompt.Run()
	if err != nil {
		return false
	}

	result = strings.ToLower(strings.TrimSpace(result))
	return result == "y" || result == "yes" || result == ""
}

// Input prompts the user for text input with default value shown
func Input(label string, defaultValue string) (string, error) {
	// Show default value in gray if provided
	displayLabel := aurora.Bold(aurora.Cyan(label)).String()
	if defaultValue != "" {
		displayLabel = fmt.Sprintf("%s %s",
			aurora.Bold(aurora.Cyan(label)),
			aurora.Gray(12, fmt.Sprintf("[%s]", defaultValue)))
	}

	templates := &promptui.PromptTemplates{
		Prompt:  "{{ . }} ",
		Valid:   "{{ . | green }} ",
		Invalid: "{{ . | red }} ",
		Success: "{{ . | bold }} ",
	}

	prompt := promptui.Prompt{
		Label:     displayLabel,
		Default:   defaultValue,
		Templates: templates,
	}

	result, err := prompt.Run()
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(result), nil
}

// Select prompts the user to select from a list of options with arrow keys
func Select(label string, items []string) (int, string, error) {
	// Add helpful instructions
	fmt.Println(aurora.Gray(12, "Use arrow keys ↑↓ to navigate, Enter to select"))

	templates := &promptui.SelectTemplates{
		Label:    "{{ . }}",
		Active:   aurora.Sprintf("%s {{ . | cyan | bold }}", promptui.IconSelect),
		Inactive: "  {{ . }}",
		Selected: aurora.Sprintf("%s {{ . | green | bold }}", promptui.IconGood),
		Details: `
{{ "Selection:" | faint }} {{ . }}`,
	}

	// Set size based on number of items (max 15)
	size := len(items)
	if size > 15 {
		size = 15
	} else if size < 5 {
		size = 5
	}

	prompt := promptui.Select{
		Label:     aurora.Bold(aurora.Cyan(label)).String(),
		Items:     items,
		Size:      size,
		Templates: templates,
		HideHelp:  false,
	}

	return prompt.Run()
}

// MultiSelect allows selecting multiple items from a list
// Uses a checkbox-style interface where users can toggle selections by number
func MultiSelect(label string, options []string) ([]string, error) {
	if len(options) == 0 {
		return []string{}, nil
	}

	selected := make(map[int]bool)

	// Helper function to display the menu
	displayMenu := func() {
		// Clear screen for better UX
		fmt.Print("\033[H\033[2J")

		// Header
		fmt.Println(aurora.Bold(aurora.Cyan("╔══════════════════════════════════════════════════════════╗")))
		fmt.Printf("%s %s\n",
			aurora.Bold(aurora.Cyan("║")),
			aurora.Bold(aurora.White(label)))
		fmt.Println(aurora.Bold(aurora.Cyan("╚══════════════════════════════════════════════════════════╝")))
		fmt.Println()

		// Instructions
		fmt.Println(aurora.Gray(12, "Instructions:"))
		fmt.Println(aurora.Gray(12, "  • Enter numbers to toggle selection (e.g., '1' or '1,3,5')"))
		fmt.Println(aurora.Gray(12, "  • Press Enter (empty) when finished"))
		fmt.Println(aurora.Gray(12, "  • Type 'all' to select all, 'none' to clear all"))
		fmt.Println()

		// Show options with checkboxes
		for i, opt := range options {
			var checkbox, itemText string
			if selected[i] {
				checkbox = aurora.Green("✓").String()
				itemText = aurora.Bold(aurora.Green(opt)).String()
			} else {
				checkbox = aurora.Gray(12, "○").String()
				itemText = aurora.Gray(14, opt).String()
			}
			fmt.Printf("  [%s] %s. %s\n", checkbox, aurora.Cyan(fmt.Sprintf("%2d", i+1)), itemText)
		}
		fmt.Println()

		// Show current selection count
		selectedCount := 0
		for range selected {
			selectedCount++
		}
		if selectedCount > 0 {
			fmt.Printf("%s %d items selected\n\n",
				aurora.Blue("ℹ"),
				selectedCount)
		}
	}

	for {
		displayMenu()

		templates := &promptui.PromptTemplates{
			Prompt:  "{{ . }} ",
			Valid:   "{{ . | green }} ",
			Invalid: "{{ . | red }} ",
			Success: "{{ . | bold }} ",
		}

		p := promptui.Prompt{
			Label:     aurora.Cyan("Selection").String(),
			Templates: templates,
		}

		input, err := p.Run()
		if err != nil {
			return nil, err
		}

		input = strings.TrimSpace(strings.ToLower(input))

		// Empty input means done
		if input == "" {
			break
		}

		// Handle special commands
		if input == "all" {
			for i := range options {
				selected[i] = true
			}
			continue
		}

		if input == "none" || input == "clear" {
			selected = make(map[int]bool)
			continue
		}

		// Parse comma-separated numbers
		numbers := strings.Split(input, ",")
		hasError := false

		for _, numStr := range numbers {
			numStr = strings.TrimSpace(numStr)
			if numStr == "" {
				continue
			}

			var idx int
			_, err := fmt.Sscanf(numStr, "%d", &idx)
			if err != nil || idx < 1 || idx > len(options) {
				fmt.Println(aurora.Yellow(fmt.Sprintf("⚠ Invalid selection: '%s' (valid range: 1-%d)", numStr, len(options))))
				hasError = true
				continue
			}

			// Toggle selection
			selected[idx-1] = !selected[idx-1]
		}

		if hasError {
			fmt.Println(aurora.Gray(12, "Press Enter to continue..."))
			fmt.Scanln()
		}
	}

	// Build result from selected items
	var result []string
	for i, opt := range options {
		if selected[i] {
			result = append(result, opt)
		}
	}

	// Clear screen and show final selection
	fmt.Print("\033[H\033[2J")
	if len(result) > 0 {
		fmt.Printf("%s Selected %d items\n", aurora.Green("✓"), len(result))
	}

	return result, nil
}

// InputWithValidation prompts for input with a validation function
func InputWithValidation(label string, defaultValue string, validate func(string) error) (string, error) {
	// Show default value in gray if provided
	displayLabel := aurora.Bold(aurora.Cyan(label)).String()
	if defaultValue != "" {
		displayLabel = fmt.Sprintf("%s %s",
			aurora.Bold(aurora.Cyan(label)),
			aurora.Gray(12, fmt.Sprintf("[%s]", defaultValue)))
	}

	templates := &promptui.PromptTemplates{
		Prompt:  "{{ . }} ",
		Valid:   "{{ . | green }} ",
		Invalid: "{{ . | red }} ",
		Success: "{{ . | bold }} ",
	}

	prompt := promptui.Prompt{
		Label:     displayLabel,
		Default:   defaultValue,
		Templates: templates,
		Validate: func(input string) error {
			if validate != nil {
				return validate(input)
			}
			return nil
		},
	}

	result, err := prompt.Run()
	if err != nil {
		return "", err
	}

	return strings.TrimSpace(result), nil
}

// InputInt prompts for an integer input with optional range validation
func InputInt(label string, defaultValue int, min, max *int) (int, error) {
	defaultStr := fmt.Sprintf("%d", defaultValue)
	if min != nil && max != nil {
		label = fmt.Sprintf("%s (range: %d-%d)", label, *min, *max)
	} else if min != nil {
		label = fmt.Sprintf("%s (min: %d)", label, *min)
	} else if max != nil {
		label = fmt.Sprintf("%s (max: %d)", label, *max)
	}

	validate := func(input string) error {
		var num int
		_, err := fmt.Sscanf(input, "%d", &num)
		if err != nil {
			return fmt.Errorf("please enter a valid number")
		}

		if min != nil && num < *min {
			return fmt.Errorf("value must be at least %d", *min)
		}

		if max != nil && num > *max {
			return fmt.Errorf("value must be at most %d", *max)
		}

		return nil
	}

	result, err := InputWithValidation(label, defaultStr, validate)
	if err != nil {
		return 0, err
	}

	var num int
	fmt.Sscanf(result, "%d", &num)
	return num, nil
}

// InputRequired prompts for required (non-empty) input
func InputRequired(label string) (string, error) {
	validate := func(input string) error {
		if strings.TrimSpace(input) == "" {
			return fmt.Errorf("this field is required")
		}
		return nil
	}

	return InputWithValidation(label, "", validate)
}
