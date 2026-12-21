package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDefaultHistoryFileIsNextToBinary(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Skipf("os.Executable unavailable: %v", err)
	}
	want := filepath.Join(filepath.Dir(exe), HistoryFileName)
	if got := DefaultHistoryFile("rpi-1"); got != want {
		t.Fatalf("DefaultHistoryFile() = %q, want %q", got, want)
	}
}
