package grpc

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/kevinrst/control-api/proto/controlpb"
	"github.com/kevinrst/control-api/proto/metricspb"
	"github.com/kevinrst/control-api/types"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type Client struct {
	control controlpb.ControlServiceClient
	metrics metricspb.MetricsServiceClient
}

func NewIngestionClient(addr string) (*Client, error) {
	conn, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// Propagates the caller's trace context into the gRPC metadata.
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
	)
	if err != nil {
		return nil, err
	}

	return &Client{
		control: controlpb.NewControlServiceClient(conn),
		metrics: metricspb.NewMetricsServiceClient(conn),
	}, nil
}

func (c *Client) SendCommand(vehicleID uint32, cmd types.CommandRequest, ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_, err := c.control.SendCommand(ctx, &controlpb.SendCommandRequest{
		VehicleId: vehicleID,
		Command: &controlpb.Command{
			Type:  controlpb.Type(controlpb.Type_value[cmd.Type]),
			Value: cmd.Value,
		},
	})

	return err
}

func (c *Client) Stream(ctx context.Context) (metricspb.MetricsService_StreamFleetMetricsClient, error) {
	return c.metrics.StreamFleetMetrics(ctx, &metricspb.Empty{})
}

func (c *Client) StreamFleetVehicles(ctx context.Context) (metricspb.MetricsService_StreamFleetVehiclesClient, error) {
	return c.metrics.StreamFleetVehicles(ctx, &metricspb.Empty{})
}

// Router fans commands out to every ingestion node and merges their streams back.
type Router struct {
	nodes    []*Client
	metrics  shared[*metricspb.FleetMetrics]
	vehicles shared[*metricspb.FleetVehicles]
}

func NewRouter(addrs []string) (*Router, error) {
	if len(addrs) == 0 {
		return nil, errors.New("no ingestion nodes configured")
	}

	nodes := make([]*Client, 0, len(addrs))
	for _, addr := range addrs {
		c, err := NewIngestionClient(addr)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, c)
	}
	return &Router{nodes: nodes}, nil
}

// SendCommand tries each node in turn
func (r *Router) SendCommand(vehicleID uint32, cmd types.CommandRequest, ctx context.Context) error {
	var notFound, failed error
	for _, n := range r.nodes {
		err := n.SendCommand(vehicleID, cmd, ctx)
		if err == nil {
			return nil
		}
		if status.Code(err) == codes.NotFound {
			notFound = err
			continue
		}
		if failed == nil {
			failed = err
		}
	}
	if failed != nil {
		return failed
	}
	return notFound
}

// MergedMetrics subscribes one client to the shared merge of every node's metrics.
func (r *Router) MergedMetrics(ctx context.Context) <-chan *metricspb.FleetMetrics {
	return r.metrics.subscribe(ctx, func() <-chan *metricspb.FleetMetrics {
		bg := context.Background()
		return fanIn(bg, r.nodes, func(c *Client) (recv[*metricspb.FleetMetrics], error) {
			return c.Stream(bg)
		}, mergeMetrics)
	})
}

// MergedVehicles subscribes one client to the shared merge of every node's vehicles.
func (r *Router) MergedVehicles(ctx context.Context) <-chan *metricspb.FleetVehicles {
	return r.vehicles.subscribe(ctx, func() <-chan *metricspb.FleetVehicles {
		bg := context.Background()
		return fanIn(bg, r.nodes, func(c *Client) (recv[*metricspb.FleetVehicles], error) {
			return c.StreamFleetVehicles(bg)
		}, mergeVehicles)
	})
}

type recv[T any] interface {
	Recv() (T, error)
}

// fanIn runs one receiver per node and emits the merged view on every update,
// reconnecting to dead nodes and dropping their stale snapshot.
func fanIn[T any](ctx context.Context, nodes []*Client, open func(*Client) (recv[T], error), merge func([]T) T) <-chan T {
	out := make(chan T)
	latest := make([]T, len(nodes))
	var mu sync.Mutex
	var wg sync.WaitGroup

	for i, n := range nodes {
		wg.Add(1)
		go func(i int, n *Client) {
			defer wg.Done()
			for ctx.Err() == nil {
				stream, err := open(n)
				if err == nil {
					for {
						v, err := stream.Recv()
						if err != nil {
							break
						}
						mu.Lock()
						latest[i] = v
						merged := merge(latest)
						mu.Unlock()

						select {
						case out <- merged:
						case <-ctx.Done():
							return
						}
					}
				}
				// a dead node's last snapshot must stop being merged
				mu.Lock()
				var zero T
				latest[i] = zero
				mu.Unlock()
				select {
				case <-ctx.Done():
				case <-time.After(time.Second):
				}
			}
		}(i, n)
	}

	go func() {
		wg.Wait()
		close(out)
	}()

	return out
}

// shared fans one node-level stream out to every connected client, so N
// dashboards cost one fan-in instead of N.
type shared[T any] struct {
	once sync.Once
	mu   sync.Mutex
	subs map[chan T]struct{}
}

// subscribe returns merged updates for one client, starting the fan-in on the
// first subscriber. The channel closes when ctx is done.
func (s *shared[T]) subscribe(ctx context.Context, start func() <-chan T) <-chan T {
	ch := make(chan T, 1)
	s.mu.Lock()
	if s.subs == nil {
		s.subs = make(map[chan T]struct{})
	}
	s.subs[ch] = struct{}{}
	s.mu.Unlock()

	s.once.Do(func() {
		go func() {
			for v := range start() {
				s.publish(v)
			}
		}()
	})

	go func() {
		<-ctx.Done()
		s.mu.Lock()
		delete(s.subs, ch)
		close(ch)
		s.mu.Unlock()
	}()
	return ch
}

// publish sends v to every client, keeping only the newest update for slow ones.
func (s *shared[T]) publish(v T) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for ch := range s.subs {
		select {
		case ch <- v:
		default:
			select {
			case <-ch:
			default:
			}
			ch <- v
		}
	}
}

// mergeMetrics sums the counters and weights averages by active vehicles.
func mergeMetrics(latest []*metricspb.FleetMetrics) *metricspb.FleetMetrics {
	out := &metricspb.FleetMetrics{}
	var weight float64
	for _, m := range latest {
		if m == nil {
			continue
		}
		out.ActiveVehicles += m.ActiveVehicles
		out.OfflineVehicles += m.OfflineVehicles
		out.LowBatteryVehicles += m.LowBatteryVehicles
		w := float64(m.ActiveVehicles)
		out.AvgSpeedKmh += m.AvgSpeedKmh * float32(w)
		out.AvgEngineTempC += m.AvgEngineTempC * float32(w)
		weight += w
		if m.TimestampMs > out.TimestampMs {
			out.TimestampMs = m.TimestampMs
		}
	}
	if weight > 0 {
		out.AvgSpeedKmh /= float32(weight)
		out.AvgEngineTempC /= float32(weight)
	}
	return out
}

// mergeVehicles keeps one snapshot per vehicle across nodes, re-sorted by id.
func mergeVehicles(latest []*metricspb.FleetVehicles) *metricspb.FleetVehicles {
	out := &metricspb.FleetVehicles{}
	byID := make(map[uint32]*metricspb.VehicleSnapshot)
	for _, f := range latest {
		if f == nil {
			continue
		}
		for _, v := range f.Vehicles {
			byID[v.VehicleId] = fresher(byID[v.VehicleId], v)
		}
		if f.TimestampMs > out.TimestampMs {
			out.TimestampMs = f.TimestampMs
		}
	}
	for _, v := range byID {
		out.Vehicles = append(out.Vehicles, v)
	}
	slices.SortFunc(out.Vehicles, func(a, b *metricspb.VehicleSnapshot) int {
		return cmp.Compare(a.VehicleId, b.VehicleId)
	})
	return out
}

// fresher keeps the snapshot worth showing
func fresher(cur, cand *metricspb.VehicleSnapshot) *metricspb.VehicleSnapshot {
	if cur == nil {
		return cand
	}
	if cand == nil {
		return cur
	}
	if cur.Online != cand.Online {
		if cur.Online {
			return cur
		}
		return cand
	}
	if cand.LastTelemetryMs > cur.LastTelemetryMs {
		return cand
	}
	return cur
}
