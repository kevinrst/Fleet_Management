package grpc

import (
	"context"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kevinrst/control-api/proto/metricspb"
	"google.golang.org/grpc"
)

func TestMergeMetrics(t *testing.T) {
	latest := []*metricspb.FleetMetrics{
		{ActiveVehicles: 300, OfflineVehicles: 10, LowBatteryVehicles: 4, AvgSpeedKmh: 60, AvgEngineTempC: 80, TimestampMs: 100},
		nil,
		{ActiveVehicles: 100, OfflineVehicles: 5, LowBatteryVehicles: 1, AvgSpeedKmh: 40, AvgEngineTempC: 60, TimestampMs: 200},
	}

	m := mergeMetrics(latest)
	if m.ActiveVehicles != 400 || m.OfflineVehicles != 15 || m.LowBatteryVehicles != 5 {
		t.Errorf("counters = %+v, want 400/15/5", m)
	}
	// weighted by active vehicles: (60*300 + 40*100) / 400
	if m.AvgSpeedKmh != 55 {
		t.Errorf("avg speed = %v, want 55", m.AvgSpeedKmh)
	}
	if m.AvgEngineTempC != 75 {
		t.Errorf("avg temp = %v, want 75", m.AvgEngineTempC)
	}
	if m.TimestampMs != 200 {
		t.Errorf("timestamp = %d, want 200", m.TimestampMs)
	}
}

func TestMergeMetricsWithoutNodes(t *testing.T) {
	m := mergeMetrics([]*metricspb.FleetMetrics{nil, nil})
	if m.ActiveVehicles != 0 || m.AvgSpeedKmh != 0 || m.AvgEngineTempC != 0 {
		t.Errorf("got %+v, want zeros", m)
	}
}

func TestMergeVehicles(t *testing.T) {
	latest := []*metricspb.FleetVehicles{
		{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 7}, {VehicleId: 3}}, TimestampMs: 100},
		nil,
		{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 5}}, TimestampMs: 150},
	}

	m := mergeVehicles(latest)
	ids := make([]uint32, 0, len(m.Vehicles))
	for _, v := range m.Vehicles {
		ids = append(ids, v.VehicleId)
	}
	if want := []uint32{3, 5, 7}; !slices.Equal(ids, want) {
		t.Errorf("ids = %v, want %v", ids, want)
	}
	if m.TimestampMs != 150 {
		t.Errorf("timestamp = %d, want 150", m.TimestampMs)
	}
}

type stubMetrics struct {
	metricspb.UnimplementedMetricsServiceServer
	fleet    *metricspb.FleetMetrics
	vehicles *metricspb.FleetVehicles
	interval time.Duration // 0: single send then the stream ends
	hold     time.Duration // keep the stream open this long after a single send
	streams  atomic.Int32  // metric streams opened against this stub
}

func (s *stubMetrics) StreamFleetMetrics(_ *metricspb.Empty, stream metricspb.MetricsService_StreamFleetMetricsServer) error {
	s.streams.Add(1)
	if s.fleet == nil {
		return nil
	}
	for {
		if err := stream.Send(s.fleet); err != nil {
			return err
		}
		if s.interval == 0 {
			if s.hold == 0 {
				return nil
			}
			select {
			case <-stream.Context().Done():
				return stream.Context().Err()
			case <-time.After(s.hold):
			}
			return nil
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(s.interval):
		}
	}
}

func (s *stubMetrics) StreamFleetVehicles(_ *metricspb.Empty, stream metricspb.MetricsService_StreamFleetVehiclesServer) error {
	if s.vehicles == nil {
		return nil
	}
	for {
		if err := stream.Send(s.vehicles); err != nil {
			return err
		}
		if s.interval == 0 {
			return nil
		}
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-time.After(s.interval):
		}
	}
}

func startMetricsStub(t *testing.T, stub *stubMetrics) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	srv := grpc.NewServer()
	metricspb.RegisterMetricsServiceServer(srv, stub)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	return lis.Addr().String()
}

func TestFanInMergesBothNodes(t *testing.T) {
	addrA := startMetricsStub(t, &stubMetrics{
		fleet:    &metricspb.FleetMetrics{ActiveVehicles: 300},
		vehicles: &metricspb.FleetVehicles{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 9}, {VehicleId: 1}}},
		interval: 10 * time.Millisecond,
	})
	addrB := startMetricsStub(t, &stubMetrics{
		fleet:    &metricspb.FleetMetrics{ActiveVehicles: 100},
		vehicles: &metricspb.FleetVehicles{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 5}}},
		interval: 10 * time.Millisecond,
	})

	router, err := NewRouter([]string{addrA, addrB})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	metricsCh := router.MergedMetrics(ctx)
	vehiclesCh := router.MergedVehicles(ctx)

	var metricsDone, vehiclesDone bool
	deadline := time.After(5 * time.Second)
	for !metricsDone || !vehiclesDone {
		select {
		case m := <-metricsCh:
			metricsDone = m.ActiveVehicles == 400
		case v := <-vehiclesCh:
			vehiclesDone = len(v.Vehicles) == 3
		case <-deadline:
			t.Fatalf("fan-in incomplete: metrics=%v vehicles=%v", metricsDone, vehiclesDone)
		}
	}
}

// A node that dies mid-stream must stop contributing its last snapshot.
func TestFanInDropsNodeThatStopsSending(t *testing.T) {
	addrA := startMetricsStub(t, &stubMetrics{
		fleet:    &metricspb.FleetMetrics{ActiveVehicles: 300},
		interval: 10 * time.Millisecond,
	})
	addrB := startMetricsStub(t, &stubMetrics{
		fleet: &metricspb.FleetMetrics{ActiveVehicles: 100},
		hold:  300 * time.Millisecond,
	})

	router, err := NewRouter([]string{addrA, addrB})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	metricsCh := router.MergedMetrics(ctx)
	sawBoth := false
	deadline := time.After(3 * time.Second)
	for {
		select {
		case m := <-metricsCh:
			if m.ActiveVehicles == 400 {
				sawBoth = true
			} else if sawBoth && m.ActiveVehicles == 300 {
				return
			}
		case <-deadline:
			t.Fatalf("sawBoth=%v: dead node's snapshot was never dropped", sawBoth)
		}
	}
}

// Every subscriber shares one fan-in instead of opening its own streams.
func TestFanInSharedAcrossSubscribers(t *testing.T) {
	stub := &stubMetrics{
		fleet:    &metricspb.FleetMetrics{ActiveVehicles: 400},
		interval: 10 * time.Millisecond,
	}
	addr := startMetricsStub(t, stub)

	router, err := NewRouter([]string{addr})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	recv400 := func(ch <-chan *metricspb.FleetMetrics) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case m := <-ch:
				if m.ActiveVehicles == 400 {
					return
				}
			case <-deadline:
				t.Fatal("subscriber never received merged metrics")
			}
		}
	}

	recv400(router.MergedMetrics(ctx))
	recv400(router.MergedMetrics(ctx))

	if got := stub.streams.Load(); got != 1 {
		t.Errorf("node served %d metric streams, want 1 shared stream", got)
	}
}

func TestMergeVehiclesDeduplicatesAcrossNodes(t *testing.T) {
	latest := []*metricspb.FleetVehicles{
		{Vehicles: []*metricspb.VehicleSnapshot{
			{VehicleId: 1, Online: true, LastTelemetryMs: 100},
			{VehicleId: 2, Online: false, LastTelemetryMs: 50},
		}},
		{Vehicles: []*metricspb.VehicleSnapshot{
			{VehicleId: 2, Online: true, LastTelemetryMs: 60},
			{VehicleId: 3, Online: true, LastTelemetryMs: 70},
		}},
	}

	m := mergeVehicles(latest)
	ids := make([]uint32, 0, len(m.Vehicles))
	byID := map[uint32]*metricspb.VehicleSnapshot{}
	for _, v := range m.Vehicles {
		ids = append(ids, v.VehicleId)
		byID[v.VehicleId] = v
	}
	if want := []uint32{1, 2, 3}; !slices.Equal(ids, want) {
		t.Errorf("ids = %v, want %v", ids, want)
	}
	if !byID[2].Online {
		t.Errorf("vehicle 2 = online %v, want online copy to beat offline", byID[2].Online)
	}

	// both copies online: the fresher telemetry wins
	m = mergeVehicles([]*metricspb.FleetVehicles{
		{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 7, Online: true, LastTelemetryMs: 100}}},
		{Vehicles: []*metricspb.VehicleSnapshot{{VehicleId: 7, Online: true, LastTelemetryMs: 200}}},
	})
	if got := m.Vehicles[0].LastTelemetryMs; got != 200 {
		t.Errorf("vehicle 7 LastTelemetryMs = %d, want 200", got)
	}
}
