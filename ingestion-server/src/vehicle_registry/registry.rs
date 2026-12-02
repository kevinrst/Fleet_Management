use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{RwLock, mpsc};
use tokio::task::JoinSet;
use tonic::Status;

use crate::error::{IngestionError, Result};
use crate::pb::vehicle::Command;

pub type CommandSender = mpsc::Sender<std::result::Result<Command, Status>>;

#[derive(Clone)]
pub struct VehicleRegistry {
    inner: Arc<RwLock<HashMap<u32, CommandSender>>>,
}

impl VehicleRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn register(&self, vehicle_id: u32, sender: CommandSender) -> Result<()> {
        let mut registry = self.inner.write().await;

        if registry.contains_key(&vehicle_id) {
            return Err(IngestionError::VehicleAlreadyConnected(vehicle_id));
        }

        registry.insert(vehicle_id, sender);
        Ok(())
    }

    pub async fn unregister(&self, vehicle_id: u32) {
        self.inner.write().await.remove(&vehicle_id);
    }

    pub async fn send_command(&self, vehicle_id: u32, cmd: Command) -> Result<()> {
        let map = self.inner.read().await;
        let sender = map
            .get(&vehicle_id)
            .ok_or(IngestionError::VehicleNotFound(vehicle_id))?;

        sender
            .send(Ok(cmd))
            .await
            .map_err(|_| IngestionError::CommandChannelClosed(vehicle_id))
    }

    pub async fn shutdown(&self) {
        tracing::info!("shutting down vehicle registry");

        let senders: Vec<_> = {
            let mut registry = self.inner.write().await;
            registry.drain().collect()
        };

        let mut set = JoinSet::new();
        for (_, sender) in senders {
            set.spawn(async move {
                let _ = sender
                    .send(Err(Status::unavailable("Server shutting down")))
                    .await;
            });
        }
        set.join_all().await;

        tracing::info!("vehicle registry shutdown complete");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::vehicle::Type;

    fn ping() -> Command {
        Command {
            r#type: Type::Ping as i32,
            value: 7,
        }
    }

    #[tokio::test]
    async fn register_send_unregister_roundtrip() {
        let registry = VehicleRegistry::new();
        let (tx, mut rx) = mpsc::channel(8);

        registry.register(42, tx).await.unwrap();
        registry.send_command(42, ping()).await.unwrap();

        let cmd = rx.recv().await.unwrap().unwrap();
        assert_eq!(cmd.r#type, Type::Ping as i32);
        assert_eq!(cmd.value, 7);

        registry.unregister(42).await;
        assert!(registry.send_command(42, ping()).await.is_err());
    }

    #[tokio::test]
    async fn rejects_duplicate_registration() {
        let registry = VehicleRegistry::new();
        let (tx1, _rx1) = mpsc::channel(8);
        let (tx2, _rx2) = mpsc::channel(8);

        registry.register(42, tx1).await.unwrap();
        let err = registry.register(42, tx2).await.unwrap_err();

        assert!(matches!(err, IngestionError::VehicleAlreadyConnected(42)));
    }

    #[tokio::test]
    async fn unknown_vehicle_is_not_found() {
        let registry = VehicleRegistry::new();

        let err = registry.send_command(42, ping()).await.unwrap_err();

        assert_eq!(Status::from(err).code(), tonic::Code::NotFound);
    }
}
