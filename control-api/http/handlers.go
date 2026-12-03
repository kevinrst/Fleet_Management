package http

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/kevinrst/control-api/grpc"
	"github.com/kevinrst/control-api/types"
	"github.com/labstack/echo/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Handler struct {
	router *grpc.Router
}

func NewHandler(router *grpc.Router) *Handler {
	return &Handler{router}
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

	err = h.router.SendCommand(uint32(vehicleID), req, c.Request().Context())
	if err != nil {
		if status.Code(err) == codes.NotFound {
			return c.JSON(http.StatusNotFound, echo.Map{
				"error": "vehicle not found",
			})
		}
		return c.JSON(http.StatusInternalServerError, echo.Map{
			"error": err.Error(),
		})
	}

	return c.JSON(http.StatusOK, echo.Map{
		"success": true,
	})
}

func (h *Handler) MetricsSSE(c echo.Context) error {
	return streamSSE(c, "fleet_metrics", h.router.MergedMetrics(c.Request().Context()))
}

func (h *Handler) VehiclesSSE(c echo.Context) error {
	return streamSSE(c, "fleet_vehicles", h.router.MergedVehicles(c.Request().Context()))
}

// streamSSE forwards merged fleet state until the client disconnects.
func streamSSE[T any](c echo.Context, name string, ch <-chan T) error {
	res := c.Response()
	res.Header().Set(echo.HeaderContentType, "text/event-stream")
	res.Header().Set(echo.HeaderCacheControl, "no-cache")
	res.Header().Set(echo.HeaderConnection, "keep-alive")
	res.WriteHeader(http.StatusOK)

	for {
		select {
		case v, ok := <-ch:
			if !ok {
				slog.Info("sse stream ended", "stream", name)
				return nil
			}

			payload, err := json.Marshal(v)
			if err != nil {
				continue
			}

			res.Write([]byte("data: "))
			res.Write(payload)
			res.Write([]byte("\n\n"))

			if flusher, ok := res.Writer.(http.Flusher); ok {
				flusher.Flush()
			}
		case <-c.Request().Context().Done():
			slog.Info("sse client disconnected", "stream", name)
			return nil
		}
	}
}
