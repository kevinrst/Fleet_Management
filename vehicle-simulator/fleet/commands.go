package fleet

import (
	"log"
	"time"

	"github.com/kevinrst/vehicle-simulator/proto/vehiclepb"
)

func (v *Vehicle) commandLoop() {
	for {
		select {
		case <-v.stop:
			return
		default:
		}

		cmd, err := v.stream.Recv()
		if err != nil {
			return
		}

		switch cmd.Type {
		case vehiclepb.Type_SHUTDOWN:
			log.Printf("[veh %d] received SHUTDOWN", v.ID)
			v.shutdown()
			return

		case vehiclepb.Type_UPDATE_RATE:
			v.UpdateInterval = time.Millisecond * time.Duration(cmd.Value)
			log.Printf("[veh %d] update interval -> %dms", v.ID, cmd.Value)

		case vehiclepb.Type_PING:
			log.Printf("[veh %d] received PING", v.ID)

		default:
			log.Printf("[veh %d] unknown command", v.ID)
		}
	}
}
