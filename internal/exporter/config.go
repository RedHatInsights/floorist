package exporter

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
)

// Config holds the exporter configuration. Every field is populated from the process
// environment, with the Clowder-provided configuration (see ACG_CONFIG) taking
// precedence for the database connection, exactly like the previous Python exporter did.
type Config struct {
	DatabaseSSLMode string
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

// clowderConfig is the subset of the app-common `ACG_CONFIG` document that the exporter
// uses.
type clowderConfig struct {
	Database *struct {
		Hostname string `json:"hostname"`
		Name     string `json:"name"`
		Username string `json:"username"`
		Password string `json:"password"`
	} `json:"database"`
}

// LoadClowderConfig returns the Clowder configuration. Clowder is considered enabled when
// ACG_CONFIG is set to a readable file, which is the contract of app-common-python; the
// CLOWDER_ENABLED environment variable is not consulted because nothing sets it in a
// Clowder deployment.
func LoadClowderConfig() (*clowderConfig, bool) {
	path := os.Getenv("ACG_CONFIG")
	if path == "" {
		return nil, false
	}
	data, err := os.ReadFile(path) //nolint:gosec // path comes from the deployment, not from user input
	if err != nil {
		return nil, false
	}
	var cfg clowderConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, false
	}
	return &cfg, true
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
		DatabaseSSLMode: os.Getenv("PGSSLMODE"),
		FloorplanFile:   os.Getenv("FLOORPLAN_FILE"),
		LogLevel:        os.Getenv("LOGLEVEL"),
	}
	if acg, ok := LoadClowderConfig(); ok && acg.Database != nil {
		cfg.DatabaseHost = acg.Database.Hostname
		cfg.DatabaseName = acg.Database.Name
		cfg.DatabaseUser = acg.Database.Username
		cfg.DatabasePass = acg.Database.Password
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// validate mirrors the checks the Python exporter performed before doing any work, so a
// misconfigured CronJob fails immediately with an actionable message.
func (c *Config) validate() error {
	if err := c.validateOf("AWS_BUCKET", c.BucketName); err != nil {
		return err
	}
	if c.FloorplanFile == "" {
		return errors.New("FLOORPLAN_FILE is not set")
	}
	if err := c.validateFloorplanFile(); err != nil {
		return err
	}
	if c.DatabaseHost == "" {
		return errors.New("database host is not defined (POSTGRES_SERVICE_HOST or ACG_CONFIG)")
	}
	if c.DatabaseName == "" {
		return errors.New("database name is not defined (POSTGRESQL_DATABASE or ACG_CONFIG)")
	}
	if c.DatabaseUser == "" {
		return errors.New("database user is not defined (POSTGRESQL_USER or ACG_CONFIG)")
	}
	if c.DatabasePass == "" {
		return errors.New("database password is not defined (POSTGRESQL_PASSWORD or ACG_CONFIG)")
	}
	return nil
}

func (c *Config) validateOf(name, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s is not set", name)
	}
	return nil
}

func (c *Config) validateFloorplanFile() error {
	info, err := os.Stat(c.FloorplanFile)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("floorplan file %q does not exist", c.FloorplanFile)
		}
		return fmt.Errorf("floorplan file %q: %w", c.FloorplanFile, err)
	}
	if info.IsDir() {
		return fmt.Errorf("floorplan file %q is a directory", c.FloorplanFile)
	}
	f, err := os.Open(c.FloorplanFile) //nolint:gosec // validated above
	if err != nil {
		return fmt.Errorf("floorplan file %q is not readable: %w", c.FloorplanFile, err)
	}
	return f.Close()
}
