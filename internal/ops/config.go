package ops

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"trailhandoff/internal/api"
	"trailhandoff/internal/model"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func required(name string) (string, error) {
	value := os.Getenv(name)
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func settingDuration(name string, fallback, low, high time.Duration) (time.Duration, error) {
	raw := env(name, fallback.String())
	value, err := time.ParseDuration(raw)
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("%s must be a duration between %s and %s", name, low, high)
	}
	return value, nil
}

func settingInt(name string, fallback, low, high int) (int, error) {
	raw := env(name, strconv.Itoa(fallback))
	value, err := strconv.Atoi(raw)
	if err != nil || value < low || value > high {
		return 0, fmt.Errorf("%s must be between %d and %d", name, low, high)
	}
	return value, nil
}

func clusterKey() (string, error) {
	value, err := required("TRAIL_CLUSTER_KEY")
	if err != nil {
		return "", err
	}
	if len(value) < 16 || len(value) > 256 || strings.TrimSpace(value) != value {
		return "", fmt.Errorf("TRAIL_CLUSTER_KEY must contain between 16 and 256 characters with no surrounding spaces")
	}
	return value, nil
}

func configuredDevices(key string, timeout time.Duration) (map[string]*api.Client, error) {
	source, err := required("TRAIL_SIMULATORS")
	if err != nil {
		return nil, err
	}
	catalog := make(map[string]*api.Client)
	for _, raw := range strings.Split(source, ",") {
		name, target, ok := strings.Cut(strings.TrimSpace(raw), "=")
		if !ok {
			return nil, fmt.Errorf("TRAIL_SIMULATORS entries must use simulator=http://origin")
		}
		if err := model.Name(name, "simulator"); err != nil {
			return nil, err
		}
		if catalog[name] != nil {
			return nil, fmt.Errorf("simulator %s is configured more than once", name)
		}
		c, err := api.NewClient(target, key, timeout)
		if err != nil {
			return nil, fmt.Errorf("simulator %s: %w", name, err)
		}
		catalog[name] = c
	}
	if len(catalog) > 32 {
		return nil, fmt.Errorf("at most 32 simulator endpoints may be configured")
	}
	return catalog, nil
}
