package config

import (
	"fmt"
	"net"
	"strconv"
	"strings"
)

// Config holds process startup configuration. By default (BusinessEnabled=false),
// EventWorks runs the minimal Foundation health-only HTTP runtime without
// requiring PostgreSQL, Kafka, or authentication configuration.
type Config struct {
	HTTPAddr           string
	BusinessEnabled    bool
	BusinessConfigFile string
	Business           *BusinessConfig
}

func Load(lookup func(string) (string, bool)) (Config, error) {
	addr := "127.0.0.1:8080"
	if v, ok := lookup("EVENTWORKS_HTTP_ADDR"); ok {
		addr = v
	}

	businessEnabled := false
	if v, ok := lookup("EVENTWORKS_BUSINESS_ENABLED"); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "", "false":
			businessEnabled = false
		case "true":
			businessEnabled = true
		default:
			return Config{}, fmt.Errorf("EVENTWORKS_BUSINESS_ENABLED must be \"true\" or \"false\"")
		}
	}

	var businessCfg *BusinessConfig
	var cfgFile string
	if businessEnabled {
		cfgFile, _ = lookup("EVENTWORKS_CONFIG_FILE")
		var err error
		businessCfg, err = LoadBusinessConfigFile(cfgFile, lookup)
		if err != nil {
			return Config{}, err
		}
		if businessCfg.HTTPAddr != "" {
			addr = businessCfg.HTTPAddr
		}
	}

	if err := validateHTTPAddr(addr); err != nil {
		return Config{}, err
	}
	if businessCfg != nil {
		businessCfg.HTTPAddr = addr
	}
	return Config{
		HTTPAddr:           addr,
		BusinessEnabled:    businessEnabled,
		BusinessConfigFile: cfgFile,
		Business:           businessCfg,
	}, nil
}

func validateHTTPAddr(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("EVENTWORKS_HTTP_ADDR must be host:port")
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("EVENTWORKS_HTTP_ADDR port must be 1–65535")
	}
	return nil
}
