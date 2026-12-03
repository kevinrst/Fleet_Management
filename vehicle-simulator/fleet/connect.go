package fleet

import (
	"context"
	"errors"
	"sync"

	"github.com/kevinrst/vehicle-simulator/proto/vehiclepb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type Stream interface {
	Send(*vehiclepb.Telemetry) error
	Recv() (*vehiclepb.Command, error)
	Close() error
}

type VehicleStream struct {
	stream vehiclepb.VehicleTelemetryService_StreamTelemetryClient
	conn   *grpc.ClientConn
	once   sync.Once
}

func (s *VehicleStream) Send(t *vehiclepb.Telemetry) error {
	return s.stream.Send(t)
}

func (s *VehicleStream) Recv() (*vehiclepb.Command, error) {
	return s.stream.Recv()
}

// Close ends the stream and drops the connection so the server unregisters promptly.
func (s *VehicleStream) Close() error {
	var err error
	s.once.Do(func() {
		s.stream.CloseSend()
		err = s.conn.Close()
	})
	return err
}

func connectVehicleStream(addr string) (Stream, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}

	stream, err := vehiclepb.NewVehicleTelemetryServiceClient(conn).StreamTelemetry(context.Background())
	if err != nil {
		conn.Close()
		return nil, err
	}

	return &VehicleStream{stream: stream, conn: conn}, nil
}

// connectAny tries nodes in rendezvous-hash order until one accepts the vehicle.
func connectAny(id uint32, nodes []string) (Stream, string, error) {
	if len(nodes) == 0 {
		return nil, "", errors.New("no ingestion nodes configured")
	}

	var errs []error
	for _, addr := range preferredOrder(id, nodes) {
		s, err := connectVehicleStream(addr)
		if err == nil {
			return s, addr, nil
		}
		errs = append(errs, err)
	}
	return nil, "", errors.Join(errs...)
}
