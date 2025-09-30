package display

import (
	"bytes"
	"io"
	"os"
	"strings"
	"testing"
)

// captureOutput captures stdout during function execution
func captureOutput(f func()) string {
	old := os.Stdout
	r, w, _ := os.Pipe()
	os.Stdout = w

	f()

	w.Close()
	os.Stdout = old

	var buf bytes.Buffer
	io.Copy(&buf, r)
	return buf.String()
}

func TestBanner(t *testing.T) {
	output := captureOutput(func() {
		Banner()
	})

	if !strings.Contains(output, "DynamoDB Utilities") {
		t.Error("Banner should contain 'DynamoDB Utilities'")
	}
	if !strings.Contains(output, "Interactive CLI") {
		t.Error("Banner should contain 'Interactive CLI'")
	}
}

func TestSuccess(t *testing.T) {
	output := captureOutput(func() {
		Success("Test message")
	})

	if !strings.Contains(output, "Test message") {
		t.Error("Success should output the message")
	}
	if !strings.Contains(output, "✓") {
		t.Error("Success should contain checkmark")
	}
}

func TestError(t *testing.T) {
	output := captureOutput(func() {
		Error("Error message")
	})

	if !strings.Contains(output, "Error message") {
		t.Error("Error should output the message")
	}
	if !strings.Contains(output, "✗") {
		t.Error("Error should contain X mark")
	}
}

func TestInfo(t *testing.T) {
	output := captureOutput(func() {
		Info("Info message")
	})

	if !strings.Contains(output, "Info message") {
		t.Error("Info should output the message")
	}
	if !strings.Contains(output, "ℹ") {
		t.Error("Info should contain info icon")
	}
}

func TestWarning(t *testing.T) {
	output := captureOutput(func() {
		Warning("Warning message")
	})

	if !strings.Contains(output, "Warning message") {
		t.Error("Warning should output the message")
	}
	if !strings.Contains(output, "⚠") {
		t.Error("Warning should contain warning icon")
	}
}

func TestHeader(t *testing.T) {
	output := captureOutput(func() {
		Header("Test Header")
	})

	if !strings.Contains(output, "Test Header") {
		t.Error("Header should output the message")
	}
	if !strings.Contains(output, "═══") {
		t.Error("Header should contain decoration")
	}
}

func TestSummary(t *testing.T) {
	output := captureOutput(func() {
		Summary("Test Summary", map[string]string{
			"Key1": "Value1",
			"Key2": "Value2",
		})
	})

	if !strings.Contains(output, "Test Summary") {
		t.Error("Summary should contain title")
	}
	if !strings.Contains(output, "Key1") || !strings.Contains(output, "Value1") {
		t.Error("Summary should contain key-value pairs")
	}
	if !strings.Contains(output, "Key2") || !strings.Contains(output, "Value2") {
		t.Error("Summary should contain all key-value pairs")
	}
}

func TestSpinner(t *testing.T) {
	s := Spinner("Loading...")
	if s == nil {
		t.Error("Spinner should not be nil")
	}
	s.Stop()
}
