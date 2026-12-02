use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::pb::metrics::{FleetMetrics, FleetVehicles, VehicleSnapshot};
use crate::state::state_store::StateStore;

#[derive(Clone)]
pub struct MetricsAggregator {
    store: StateStore,
}

const ACTIVITY_TIMEOUT: Duration = Duration::from_secs(5);

impl MetricsAggregator {
    pub fn new(store: StateStore) -> Self {
        Self { store }
    }

    pub async fn compute(&self) -> FleetMetrics {
        let snapshot = self.store.snapshot().await;
        let now = Instant::now();

        let mut active = 0;
        let mut offline = 0;
        let mut low_battery = 0;

        let mut speed_sum = 0.0;
        let mut temp_sum = 0.0;

        for v in snapshot.values() {
            if now.duration_since(v.last_seen) < ACTIVITY_TIMEOUT {
                active += 1;
                speed_sum += v.speed_kmh;
                temp_sum += v.engine_temp;

                if v.battery < 10 {
                    low_battery += 1;
                }
            } else {
                offline += 1;
            }
        }

        let count = active.max(1) as f32;

        FleetMetrics {
            active_vehicles: active,
            offline_vehicles: offline,
            low_battery_vehicles: low_battery,
            avg_speed_kmh: speed_sum / count,
            avg_engine_temp_c: temp_sum / count,
            timestamp_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64,
        }
    }

    pub async fn fleet_vehicles_snapshot(&self) -> FleetVehicles {
        let snapshot = self.store.snapshot().await;
        let now = Instant::now();

        let mut vehicles: Vec<VehicleSnapshot> = snapshot
            .into_iter()
            .map(|(id, v)| {
                let online = now.duration_since(v.last_seen) < ACTIVITY_TIMEOUT;
                VehicleSnapshot {
                    vehicle_id: id,
                    lat: v.lat,
                    lon: v.lon,
                    speed_kmh: v.speed_kmh,
                    battery_percent: v.battery,
                    engine_temp_c: v.engine_temp,
                    last_telemetry_ms: v.last_telemetry_ms,
                    online,
                }
            })
            .collect();

        vehicles.sort_by_key(|v| v.vehicle_id);

        FleetVehicles {
            vehicles,
            timestamp_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::vehicle_state::VehicleState;

    fn state(speed: f32, battery: u32, temp: f32, age: Duration) -> VehicleState {
        VehicleState {
            lat: 0.0,
            lon: 0.0,
            speed_kmh: speed,
            battery,
            engine_temp: temp,
            last_telemetry_ms: 0,
            last_seen: Instant::now() - age,
        }
    }

    #[tokio::test]
    async fn classifies_active_offline_and_low_battery() {
        let store = StateStore::new();
        store.upsert(1, state(50.0, 80, 90.0, Duration::ZERO)).await;
        store
            .upsert(2, state(100.0, 5, 100.0, Duration::ZERO))
            .await;
        store
            .upsert(3, state(60.0, 50, 80.0, Duration::from_secs(60)))
            .await;

        let m = MetricsAggregator::new(store).compute().await;

        assert_eq!(m.active_vehicles, 2);
        assert_eq!(m.offline_vehicles, 1);
        assert_eq!(m.low_battery_vehicles, 1);
        assert!((m.avg_speed_kmh - 75.0).abs() < 0.001);
        assert!((m.avg_engine_temp_c - 95.0).abs() < 0.001);
    }

    #[tokio::test]
    async fn empty_store_reports_zero_averages() {
        let m = MetricsAggregator::new(StateStore::new()).compute().await;

        assert_eq!(m.active_vehicles, 0);
        assert_eq!(m.offline_vehicles, 0);
        assert_eq!(m.avg_speed_kmh, 0.0);
        assert_eq!(m.avg_engine_temp_c, 0.0);
    }
}
