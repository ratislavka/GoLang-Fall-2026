package main

import (
	"SIS1/task"
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	manager := task.NewManager(task.TextProcessor{})
	if err := manager.Start(2, 3); err != nil {
		log.Print(err)
		return
	}
	server := &http.Server{
		Addr:         ":8080",
		Handler:      newHandler(manager),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	serverErrors := make(chan error, 1)
	go func() {
		log.Println("Server listening on http://localhost:8080")
		serverErrors <- server.ListenAndServe()
	}()
	select {
	case <-ctx.Done():
		log.Println("Shutting down")
	case err := <-serverErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			log.Println("Server error:", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := shutdown(shutdownCtx, server, manager); err != nil {
		log.Println("Shutdown error:", err)
		return
	}
	log.Println("Shutdown complete")
}

func shutdown(ctx context.Context, server *http.Server, manager *task.Manager) error {
	manager.BeginShutdown()
	serverErr := server.Shutdown(ctx)
	if serverErr != nil {
		_ = server.Close()
	}
	workerErr := manager.Shutdown(ctx)
	return errors.Join(serverErr, workerErr)
}
