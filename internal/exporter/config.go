package exporter

import (
	"encoding/json"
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
	// Clowder: ACG_CONFIG contains database {hostname,name,username,password} and objectStore elsewhere.
	// Load before falling back to env, so Clowder deployments get DB without POSTGRES_*.
	if acg := os.Getenv("ACG_CONFIG"); acg != "" {
		var acgCfg struct {
			Database *struct {
				Hostname string `json:"hostname"`
				Name     string `json:"name"`
				Username string `json:"username"`
				Password string `json:"password"`
			} `json:"database"`
		}
		if err := json.Unmarshal([]byte(acg), &acgCfg); err == nil && acgCfg.Database != nil {
			if acgCfg.Database.Hostname != "" {
				cfg.DatabaseHost = acgCfg.Database.Hostname
			}
			if acgCfg.Database.Name != "" {
				cfg.DatabaseName = acgCfg.Database.Name
			}
			if acgCfg.Database.Username != "" {
				cfg.DatabaseUser = acgCfg.Database.Username
			}
			if acgCfg.Database.Password != "" {
				cfg.DatabasePass = acgCfg.Database.Password
			}
		}
		// Also support app-common clowder config file via CLOWDER_ENABLED + ACG_CONFIG file path
	}
	if v := os.Getenv("CLOWDER_ENABLED"); v == "true" || v == "1" {
		// If still missing, try loaded clowder file via ACG_CONFIG path (some envs mount file)
		if cfg.DatabaseHost == "" {
			if data, err := os.ReadFile(os.Getenv("ACG_CONFIG")); err == nil {
				var acgCfg struct {
					Database *struct {
						Hostname string `json:"hostname"`
						Name     string `json:"name"`
						Username string `json:"username"`
						Password string `json:"password"`
					} `json:"database"`
				}
				if err := json.Unmarshal(data, &acgCfg); err == nil && acgCfg.Database != nil {
					cfg.DatabaseHost = acgCfg.Database.Hostname
					cfg.DatabaseName = acgCfg.Database.Name
					cfg.DatabaseUser = acgCfg.Database.Username
					cfg.DatabasePass = acgCfg.Database.Password
				}
			}
		}
	}
	if cfg.BucketName == "" {
		return nil, fmt.Errorf("AWS_BUCKET not set")
	}
	if cfg.FloorplanFile == "" {
		return nil, fmt.Errorf("FLOORPLAN_FILE not set")
	}
	return cfg, nil
}
