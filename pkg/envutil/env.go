package envutil

import (
	"os"
	"strconv"
	"time"
)

// GetEnv returns value of environmental variable specified by key. If lookup fails fallback is returned.
func GetEnv(key, fallback string) string {
	if val, ok := os.LookupEnv(key); ok {
		return val
	}
	return fallback
}

// GetDurationEnv parses a positive duration from the environment variable named by key,
// returning fallback if unset or invalid.
func GetDurationEnv(key string, fallback time.Duration) time.Duration {
	if val, ok := os.LookupEnv(key); ok {
		if d, err := time.ParseDuration(val); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

// GetBoolEnv parses a boolean from the environment variable named by key,
// returning fallback if unset or invalid.
func GetBoolEnv(key string, fallback bool) bool {
	if val, ok := os.LookupEnv(key); ok {
		if b, err := strconv.ParseBool(val); err == nil {
			return b
		}
	}
	return fallback
}

// GetIntEnv parses a positive integer from the environment variable named by key,
// returning fallback if unset, invalid, or <= 0.
func GetIntEnv(key string, fallback int) int {
	if val, ok := os.LookupEnv(key); ok {
		if v, err := strconv.Atoi(val); err == nil && v > 0 {
			return v
		}
	}
	return fallback
}
