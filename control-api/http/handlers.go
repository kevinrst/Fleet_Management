package http

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/kevinrst/control-api/grpc"
	"github.com/kevinrst/control-api/types"
	"github.com/labstack/echo/v4"
)

type Handler struct {
	client *grpc.Client
}

func NewHandler(client *grpc.Client) *Handler {
	return &Handler{client}
}

func (h *Handler) Health(c echo.Context) error {
	return c.String(http.StatusOK, "ok")
}

func (h *Handler) SendCommand(c echo.Context) error {
	vehicleID, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil {
		return c.JSON(http.StatusBadRequest, echo.Map{
			"error": "invalid vehicle id",
		})
	}

	var req types.CommandRequest
	if err := c.Bind(&req); err != nil {
		return c.JSON(http.StatusBadRequest, echo.Map{
			"error": "invalid json body",
		})
	}

	if err := req.Validate(); err != nil {
		return c.JSON(http.StatusBadRequest, echo.Map{
			"error": err.Error(),
		})
	}

	err = h.client.SendCommand(uint32(vehicleID), req, c.Request().Context())
	if err != nil {
		return c.JSON(http.StatusInternalServerError, echo.Map{
			"error": err.Error(),
		})
	}

	return c.JSON(http.StatusOK, echo.Map{
		"success": true,
	})
}

func (h *Handler) MetricsSSE(c echo.Context) error {
	stream, err := h.client.Stream(c.Request().Context())
	if err != nil {
		return c.JSON(http.StatusInternalServerError, echo.Map{
			"error": err.Error(),
		})
	}

	res := c.Response()
	res.Header().Set(echo.HeaderContentType, "text/event-stream")
	res.Header().Set(echo.HeaderCacheControl, "no-cache")
	res.Header().Set(echo.HeaderConnection, "keep-alive")
	res.WriteHeader(http.StatusOK)

	for {
		metrics, err := stream.Recv()
		if err != nil {
			return streamEnded(c, "fleet_metrics", err)
		}

		payload, err := json.Marshal(metrics)
		if err != nil {
			continue
		}

		res.Write([]byte("data: "))
		res.Write(payload)
		res.Write([]byte("\n\n"))

		if flusher, ok := res.Writer.(http.Flusher); ok {
			flusher.Flush()
		}
	}
}

func (h *Handler) VehiclesSSE(c echo.Context) error {
	stream, err := h.client.StreamFleetVehicles(c.Request().Context())
	if err != nil {
		return c.JSON(http.StatusInternalServerError, echo.Map{
			"error": err.Error(),
		})
	}

	res := c.Response()
	res.Header().Set(echo.HeaderContentType, "text/event-stream")
	res.Header().Set(echo.HeaderCacheControl, "no-cache")
	res.Header().Set(echo.HeaderConnection, "keep-alive")
	res.WriteHeader(http.StatusOK)

	for {
		fleet, err := stream.Recv()
		if err != nil {
			return streamEnded(c, "fleet_vehicles", err)
		}

		payload, err := json.Marshal(fleet)
		if err != nil {
			continue
		}

		res.Write([]byte("data: "))
		res.Write(payload)
		res.Write([]byte("\n\n"))

		if flusher, ok := res.Writer.(http.Flusher); ok {
			flusher.Flush()
		}
	}
}

// Explains why an SSE stream stopped instead of returning silently.
func streamEnded(c echo.Context, name string, err error) error {
	switch {
	case c.Request().Context().Err() != nil:
		slog.Info("sse client disconnected", "stream", name)
	case errors.Is(err, io.EOF):
		slog.Info("sse stream ended", "stream", name)
	default:
		slog.Warn("sse upstream stream failed", "stream", name, "error", err)
	}
	return nil
}
