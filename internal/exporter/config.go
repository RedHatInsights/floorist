package exporter

import (
	"fmt"
	"os"
)

type Config struct {
	BucketName      string
	BucketRegion    string
	BucketEndpoint  string
	BucketAccessKey string
	BucketSecretKey string
	DatabaseHost    string
	DatabaseUser    string
	DatabasePass    string
	DatabaseName    string
	FloorplanFile   string
	LogLevel        string
}

func LoadConfig() (*Config, error) {
	cfg := &Config{
		BucketName:      os.Getenv("AWS_BUCKET"),
		BucketRegion:    os.Getenv("AWS_REGION"),
		BucketEndpoint:  os.Getenv("AWS_ENDPOINT"),
		BucketAccessKey: os.Getenv("AWS_ACCESS_KEY_ID"),
		BucketSecretKey: os.Getenv("AWS_SECRET_ACCESS_KEY"),
		DatabaseHost:    os.Getenv("POSTGRES_SERVICE_HOST"),
		DatabaseUser:    os.Getenv("POSTGRESQL_USER"),
		DatabasePass:    os.Getenv("POSTGRESQL_PASSWORD"),
		DatabaseName:    os.Getenv("POSTGRESQL_DATABASE"),
		FloorplanFile:   os.Getenv("FLOORPLAN_FILE"),
		LogLevel:        os.Getenv("LOGLEVEL"),
	}
	if cfg.BucketName == "" {
		return nil, fmt.Errorf("AWS_BUCKET not set")
	}
	if cfg.FloorplanFile == "" {
		return nil, fmt.Errorf("FLOORPLAN_FILE not set")
	}
	// Clowder support: if host empty but clowder env present, caller can inject via app-common
	return cfg, nil
}
