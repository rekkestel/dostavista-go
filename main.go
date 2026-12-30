package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	cfg, err := LoadConfig()
	if err != nil {
		log.Fatalf("Config error: %v", err)
	}

	var webSrv *WebServer
	storage := NewStorage(cfg.DataPath, cfg.DefaultRefCode, cfg.MiniAppURL, func() {
		if webSrv != nil {
			_ = webSrv.RebuildHTML()
		}
	})
	defer storage.Close()

	bot := NewTelegramBot(cfg, storage)
	webSrv, err = NewWebServer(cfg, storage, bot)
	if err != nil {
		log.Fatalf("WebServer init error: %v", err)
	}

	addr := "0.0.0.0:" + cfg.Port
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           webSrv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("Mini App & Webhook HTTP server listening on http://%s", addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	bot.SyncMenuButton(ctx)
	mode := bot.SetupMode(ctx)
	if mode == "polling" {
		go bot.RunPolling(ctx)
	}

	<-ctx.Done()
	log.Println("Shutting down gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
}
