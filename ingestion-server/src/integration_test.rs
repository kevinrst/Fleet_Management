use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;

use crate::grpc::control_service::ControlServiceImpl;
use crate::grpc::vehicle_service::VehicleTelemetryServiceImpl;
use crate::metrics::prometheus::Metrics;
use crate::pb::control::{
    Command as ControlCommand, SendCommandRequest, Type as ControlType,
    control_service_client::ControlServiceClient, control_service_server::ControlServiceServer,
};
use crate::pb::vehicle::{
    Telemetry, Type as VehicleType,
    vehicle_telemetry_service_client::VehicleTelemetryServiceClient,
    vehicle_telemetry_service_server::VehicleTelemetryServiceServer,
};
use crate::state::state_store::StateStore;
use crate::vehicle_registry::registry::VehicleRegistry;

#[tokio::test]
async fn command_reaches_a_connected_vehicle() {
    let metrics = Arc::new(Metrics::new());
    let registry = VehicleRegistry::new();

    let vehicle_service =
        VehicleTelemetryServiceImpl::new(registry.clone(), StateStore::new(), metrics.clone());
    let control_service = ControlServiceImpl::new(registry, metrics.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        Server::builder()
            .add_service(VehicleTelemetryServiceServer::new(vehicle_service))
            .add_service(ControlServiceServer::new(control_service))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await
            .unwrap();
    });

    let mut vehicle = VehicleTelemetryServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let (tx, rx) = mpsc::channel::<Telemetry>(8);
    let mut commands = vehicle
        .stream_telemetry(ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();

    tx.send(Telemetry {
        vehicle_id: 42,
        timestamp_ms: 0,
        lat: 0.0,
        lon: 0.0,
        speed_kmh: 0.0,
        battery_percent: 100,
        engine_temp_c: 0.0,
    })
    .await
    .unwrap();

    // Registration only happens once the first telemetry message lands.
    tokio::time::timeout(Duration::from_secs(5), async {
        while metrics.active_connections.get() == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("vehicle never registered");

    let mut control = ControlServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let resp = control
        .send_command(SendCommandRequest {
            vehicle_id: 42,
            command: Some(ControlCommand {
                r#type: ControlType::Ping as i32,
                value: 7,
            }),
        })
        .await
        .unwrap()
        .into_inner();

    assert!(resp.success);
    assert_eq!(metrics.commands_sent.get(), 1);

    let cmd = tokio::time::timeout(Duration::from_secs(2), commands.message())
        .await
        .expect("vehicle never received the command")
        .unwrap()
        .expect("command stream closed");

    assert_eq!(cmd.r#type, VehicleType::Ping as i32);
    assert_eq!(cmd.value, 7);

    server.abort();
}
