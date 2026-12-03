package fleet

import (
	"log"
	"math/rand/v2"
	"sync"
	"time"
)

type Vehicle struct {
	ID             uint32
	Lat, Lon       float64
	Speed          float64
	Battery        int
	EngineTemp     float64
	UpdateInterval time.Duration

	stop   chan struct{}
	once   sync.Once
	stream Stream
}

func StartVehicle(id int, nodes []string) {
	v := &Vehicle{
		ID:             uint32(id),
		Lat:            37.7749 + rand.Float64()*0.1,
		Lon:            -122.4194 + rand.Float64()*0.1,
		Speed:          30 + rand.Float64()*40,
		Battery:        100,
		EngineTemp:     60 + rand.Float64()*10,
		UpdateInterval: 500 * time.Millisecond,
		stop:           make(chan struct{}),
	}

	attempt := 0
	for {
		stream, node, err := connectAny(v.ID, nodes)
		if err != nil {
			attempt++
			log.Printf("veh %d: connect failed (attempt %d): %v", id, attempt, err)
			time.Sleep(backoff(attempt))
			continue
		}
		v.stream = stream

		alive := v.runStream()
		if v.stopped() {
			return
		}
		if alive > 10*time.Second {
			attempt = 0
		}
		attempt++
		log.Printf("veh %d: lost %s after %s, reconnecting (attempt %d)", id, node, alive.Round(time.Second), attempt)
		time.Sleep(backoff(attempt))
	}
}

func (v *Vehicle) runStream() time.Duration {
	start := time.Now()
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); v.commandLoop() }()
	go func() { defer wg.Done(); v.telemetryLoop() }()
	go func() { wg.Wait(); close(done) }()

	defer v.stream.Close()
	select {
	case <-v.stop:
		v.stream.Close()
		<-done
	case <-done:
	}
	return time.Since(start)
}

func (v *Vehicle) shutdown() {
	v.once.Do(func() { close(v.stop) })
}

func (v *Vehicle) stopped() bool {
	select {
	case <-v.stop:
		return true
	default:
		return false
	}
}
