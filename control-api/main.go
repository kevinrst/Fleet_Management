package main

import (
	"context"
	"log"

	"github.com/kevinrst/control-api/grpc"
	"github.com/kevinrst/control-api/http"
	"github.com/kevinrst/control-api/telemetry"
	"github.com/labstack/echo/v4"
	"github.com/labstack/echo/v4/middleware"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

func main() {
	shutdown, err := telemetry.Init()
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := shutdown(context.Background()); err != nil {
			log.Printf("tracer shutdown: %v", err)
		}
	}()

	ingestion, err := grpc.NewIngestionClient("localhost:50051")
	if err != nil {
		log.Fatal(err)
	}

	handler := http.NewHandler(ingestion)

	e := echo.New()

	e.Use(echo.WrapMiddleware(otelhttp.NewMiddleware("control-api")))
	e.Use(middleware.RequestID())
	e.Use(http.Observe())

	e.POST("/vehicles/:id/command", handler.SendCommand)
	e.GET("/metrics/stream", handler.MetricsSSE)
	e.GET("/vehicles/stream", handler.VehiclesSSE)
	e.GET("/health", handler.Health)
	e.GET("/metrics", echo.WrapHandler(promhttp.Handler()))

	e.Logger.Fatal(e.Start(":8080"))
}
