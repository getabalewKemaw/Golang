package config

import (
	"fmt"
	"os"
	"strings"
	"time"
)

// Config holds validated runtime settings loaded once at startup.
type Config struct {
	HTTPAddr       string
	DatabaseURL    string
	PaymentURL     string
	PaymentTimeout time.Duration
	EventTopic     string
}

// LoadFromEnv parses configuration from environment variables and validates required invariants.
func LoadFromEnv() (Config, error) {
	httpAddr := strings.TrimSpace(os.Getenv("ORDERFLOW_HTTP_ADDR"))
	if httpAddr == "" {
		httpAddr = ":8090"
	}

	paymentTimeout := 3 * time.Second
	if rawTimeout := strings.TrimSpace(os.Getenv("ORDERFLOW_PAYMENT_TIMEOUT")); rawTimeout != "" {
		parsed, err := time.ParseDuration(rawTimeout)
		if err != nil {
			return Config{}, fmt.Errorf("invalid ORDERFLOW_PAYMENT_TIMEOUT %q: %w", rawTimeout, err)
		}
		paymentTimeout = parsed
	}

	eventTopic := strings.TrimSpace(os.Getenv("ORDERFLOW_EVENT_TOPIC"))
	if eventTopic == "" {
		eventTopic = "order-events"
	}

	cfg := Config{
		HTTPAddr:       httpAddr,
		DatabaseURL:    strings.TrimSpace(os.Getenv("ORDERFLOW_DATABASE_URL")),
		PaymentURL:     strings.TrimSpace(os.Getenv("ORDERFLOW_PAYMENT_URL")),
		PaymentTimeout: paymentTimeout,
		EventTopic:     eventTopic,
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate enforces startup invariants so misconfiguration fails fast before listening.
func (cfg Config) Validate() error {
	if !strings.Contains(cfg.HTTPAddr, ":") {
		return fmt.Errorf("ORDERFLOW_HTTP_ADDR must include host:port or :port, got %q", cfg.HTTPAddr)
	}
	if cfg.PaymentTimeout <= 0 {
		return fmt.Errorf("ORDERFLOW_PAYMENT_TIMEOUT must be positive, got %s", cfg.PaymentTimeout)
	}
	return nil
}
