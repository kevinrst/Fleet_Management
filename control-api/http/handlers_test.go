package http

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	ingestion "github.com/kevinrst/control-api/grpc"
	"github.com/kevinrst/control-api/proto/controlpb"
	"github.com/labstack/echo/v4"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type stubControl struct {
	controlpb.UnimplementedControlServiceServer
	req      *controlpb.SendCommandRequest
	notFound bool
}

func (s *stubControl) SendCommand(_ context.Context, req *controlpb.SendCommandRequest) (*controlpb.SendCommandResponse, error) {
	if s.notFound {
		return nil, status.Error(codes.NotFound, "vehicle not found")
	}
	s.req = req
	return &controlpb.SendCommandResponse{Success: true, Message: "command sent"}, nil
}

func startStub(t *testing.T, stub *stubControl) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	srv := grpc.NewServer()
	controlpb.RegisterControlServiceServer(srv, stub)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	return lis.Addr().String()
}

func newRouter(t *testing.T, addrs ...string) *ingestion.Router {
	t.Helper()

	r, err := ingestion.NewRouter(addrs)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func newRequest(id, body string) (*httptest.ResponseRecorder, echo.Context) {
	e := echo.New()
	req := httptest.NewRequest(http.MethodPost, "/vehicles/"+id+"/command", strings.NewReader(body))
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	rec := httptest.NewRecorder()
	c := e.NewContext(req, rec)
	c.SetParamNames("id")
	c.SetParamValues(id)
	return rec, c
}

func TestSendCommand(t *testing.T) {
	stub := &stubControl{}
	addr := startStub(t, stub)
	handler := NewHandler(newRouter(t, addr))

	rec, c := newRequest("42", `{"type":"PING","value":7}`)
	if err := handler.SendCommand(c); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"success":true`) {
		t.Errorf("body = %s", rec.Body.String())
	}
	if stub.req.GetVehicleId() != 42 {
		t.Errorf("vehicle id = %d, want 42", stub.req.GetVehicleId())
	}
	if stub.req.GetCommand().GetType() != controlpb.Type_PING {
		t.Errorf("type = %v, want PING", stub.req.GetCommand().GetType())
	}
	if stub.req.GetCommand().GetValue() != 7 {
		t.Errorf("value = %d, want 7", stub.req.GetCommand().GetValue())
	}
}

func TestSendCommandRejectsInvalidRequests(t *testing.T) {
	addr := startStub(t, &stubControl{})
	handler := NewHandler(newRouter(t, addr))

	tests := []struct {
		name string
		id   string
		body string
	}{
		{"unknown command type", "42", `{"type":"LAUNCH"}`},
		{"invalid vehicle id", "abc", `{"type":"PING"}`},
		{"malformed json", "42", `{"type":`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, c := newRequest(tt.id, tt.body)
			if err := handler.SendCommand(c); err != nil {
				t.Fatalf("handler returned error: %v", err)
			}
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestSendCommandNotFoundWhenNoNodeHasVehicle(t *testing.T) {
	addrA := startStub(t, &stubControl{notFound: true})
	addrB := startStub(t, &stubControl{notFound: true})
	handler := NewHandler(newRouter(t, addrA, addrB))

	rec, c := newRequest("999", `{"type":"PING"}`)
	if err := handler.SendCommand(c); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}

func TestSendCommandFailsOverToHealthyNode(t *testing.T) {
	stub := &stubControl{}
	addr := startStub(t, stub)
	// 127.0.0.1:1 refuses connections, so the first node is always down.
	handler := NewHandler(newRouter(t, "127.0.0.1:1", addr))

	rec, c := newRequest("42", `{"type":"PING","value":7}`)
	if err := handler.SendCommand(c); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if stub.req.GetVehicleId() != 42 {
		t.Errorf("healthy node never received the command")
	}
}

func TestSendCommandErrorWhenAllNodesDown(t *testing.T) {
	handler := NewHandler(newRouter(t, "127.0.0.1:1"))

	rec, c := newRequest("42", `{"type":"PING"}`)
	if err := handler.SendCommand(c); err != nil {
		t.Fatalf("handler returned error: %v", err)
	}
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, body = %s", rec.Code, rec.Body.String())
	}
}
