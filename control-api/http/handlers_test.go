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
)

type stubControl struct {
	controlpb.UnimplementedControlServiceServer
	req *controlpb.SendCommandRequest
}

func (s *stubControl) SendCommand(_ context.Context, req *controlpb.SendCommandRequest) (*controlpb.SendCommandResponse, error) {
	s.req = req
	return &controlpb.SendCommandResponse{Success: true, Message: "command sent"}, nil
}

func startStub(t *testing.T) (*stubControl, string) {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	stub := &stubControl{}
	srv := grpc.NewServer()
	controlpb.RegisterControlServiceServer(srv, stub)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	return stub, lis.Addr().String()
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
	stub, addr := startStub(t)

	client, err := ingestion.NewIngestionClient(addr)
	if err != nil {
		t.Fatal(err)
	}

	rec, c := newRequest("42", `{"type":"PING","value":7}`)
	if err := NewHandler(client).SendCommand(c); err != nil {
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
	_, addr := startStub(t)

	client, err := ingestion.NewIngestionClient(addr)
	if err != nil {
		t.Fatal(err)
	}
	handler := NewHandler(client)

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
