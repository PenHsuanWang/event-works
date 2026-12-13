package config

import (
	"fmt"
	"net"
	"strconv"
)

type Config struct{ HTTPAddr string }

func Load(lookup func(string) (string, bool)) (Config, error) {
	addr := "127.0.0.1:8080"
	if v, ok := lookup("EVENTWORKS_HTTP_ADDR"); ok {
		addr = v
	}
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return Config{}, fmt.Errorf("EVENTWORKS_HTTP_ADDR must be host:port")
	}
	p, err := strconv.Atoi(port)
	if err != nil || p < 1 || p > 65535 {
		return Config{}, fmt.Errorf("EVENTWORKS_HTTP_ADDR port must be 1–65535")
	}
	return Config{HTTPAddr: addr}, nil
}
