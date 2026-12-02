package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"orderflow/internal/app"
	"orderflow/internal/config"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := config.LoadFromEnv()
	if err != nil {
		logger.Error("configuration validation failed", "error", err)
		os.Exit(1)
	}

	signalContext, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	builtApp, err := app.BuildApplication(signalContext, cfg, logger)
	if err != nil {
		logger.Error("application wiring failed", "error", err)
		os.Exit(1)
	}
	defer builtApp.Close()

	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           builtApp.HTTPHandler,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("orderflow api starting", "addr", cfg.HTTPAddr)
		if serveErr := httpServer.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			logger.Error("http server stopped with error", "error", serveErr)
			stopSignals()
		}
	}()

	<-signalContext.Done()
	logger.Info("shutdown signal received, draining connections")

	shutdownContext, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelShutdown()

	if shutdownErr := httpServer.Shutdown(shutdownContext); shutdownErr != nil {
		logger.Error("graceful shutdown failed", "error", shutdownErr)
		os.Exit(1)
	}

	logger.Info("orderflow api stopped cleanly")
}
