package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/RedHatInsights/floorist/internal/buildinfo"
	"github.com/RedHatInsights/floorist/internal/exporter"
)

func main() {
	cfg, err := exporter.LoadConfig()
	if err != nil {
		// Logging is configured from the loaded config, so a configuration failure is
		// reported with the default logger.
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}
	exporter.SetupLogging(cfg.LogLevel)
	// Logged once per Job so the pod log shows which image ran, which FIPS 140-3 module it
	// was built against, and whether the process resolved into FIPS mode on this node.
	slog.Info("starting exporter",
		"fips140_module", buildinfo.FIPSModuleVersion(),
		"fips140_mode", buildinfo.FIPSModeEnabled())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := exporter.Run(ctx, cfg); err != nil {
		slog.Error("dump run failed", "error", err)
		os.Exit(1)
	}
}
