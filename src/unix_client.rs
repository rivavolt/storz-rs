//! Unix-socket client implementing [`VaporizerControl`] against a local `volcano-daemon` socket (`$XDG_RUNTIME_DIR/volcano.sock`), speaking the fleet-convention newline-delimited JSON protocol.

use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::RwLock;
use std::time::Duration;

use async_trait::async_trait;
use futures::Stream;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

use crate::device::{DeviceInfo, DeviceModel, DeviceSettings, DeviceState};
use crate::error::StorzError;
use crate::protocol::VaporizerControl;

const RPC_TIMEOUT: Duration = Duration::from_secs(60);

/// Local vaporizer behind a `volcano-daemon` Unix domain socket.
pub struct UnixDevice {
    path: PathBuf,
    model: RwLock<DeviceModel>,
}

impl UnixDevice {
    /// Build a client for the Unix socket at `path` without issuing a probe request up front.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            model: RwLock::new(DeviceModel::VolcanoHybrid),
        }
    }

    /// Connect to the Unix socket at `path` and fetch the initial state to verify reachability.
    pub async fn connect(path: impl Into<PathBuf>) -> Result<Self, StorzError> {
        let device = Self::new(path);
        let _ = device.get_state().await?;
        Ok(device)
    }

    /// Path to the daemon's Unix socket.
    pub fn path(&self) -> &Path {
        &self.path
    }

    async fn roundtrip(&self, req: &Value) -> Result<Value, StorzError> {
        tokio::time::timeout(RPC_TIMEOUT, async {
            let mut stream = UnixStream::connect(&self.path).await.map_err(|e| {
                StorzError::Other(format!(
                    "daemon socket {} unreachable: {e}",
                    self.path.display()
                ))
            })?;
            let mut payload = serde_json::to_string(req)
                .map_err(|e| StorzError::Other(format!("encode request: {e}")))?;
            payload.push('\n');
            stream
                .write_all(payload.as_bytes())
                .await
                .map_err(|e| StorzError::Other(format!("socket write failed: {e}")))?;

            let mut line = String::new();
            let mut reader = BufReader::new(stream);
            let n = reader
                .read_line(&mut line)
                .await
                .map_err(|e| StorzError::Other(format!("socket read failed: {e}")))?;
            if n == 0 {
                return Err(StorzError::Other(
                    "daemon closed socket without replying".into(),
                ));
            }
            let reply: Value = serde_json::from_str(&line)
                .map_err(|e| StorzError::Other(format!("bad daemon reply: {e}")))?;
            if !reply["ok"].as_bool().unwrap_or(false) {
                let err = reply["error"]
                    .as_str()
                    .unwrap_or("unknown daemon error")
                    .to_string();
                return Err(StorzError::Other(err));
            }
            Ok(reply)
        })
        .await
        .map_err(|_| StorzError::Timeout)?
    }

    fn update_model(&self, value: &Value) {
        if let Some(model) = parse_model(value) {
            if let Ok(mut guard) = self.model.write() {
                *guard = model;
            }
        }
    }
}

fn parse_model(value: &Value) -> Option<DeviceModel> {
    if let Ok(m) = serde_json::from_value::<DeviceModel>(value.clone()) {
        return Some(m);
    }
    match value.as_str()? {
        "Volcano Hybrid" => Some(DeviceModel::VolcanoHybrid),
        "Venty" => Some(DeviceModel::Venty),
        "Veazy" => Some(DeviceModel::Veazy),
        "Crafty" => Some(DeviceModel::Crafty),
        _ => None,
    }
}

#[async_trait]
impl VaporizerControl for UnixDevice {
    async fn get_current_temperature(&self) -> Result<f32, StorzError> {
        self.get_state()
            .await?
            .current_temp
            .ok_or(StorzError::NotConnected)
    }

    async fn get_target_temperature(&self) -> Result<f32, StorzError> {
        self.get_state()
            .await?
            .target_temp
            .ok_or(StorzError::NotConnected)
    }

    async fn set_target_temperature(&self, celsius: f32) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "set-temp", "celsius": celsius}))
            .await?;
        Ok(())
    }

    async fn heater_on(&self) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "heater", "on": true})).await?;
        Ok(())
    }

    async fn heater_off(&self) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "heater", "on": false}))
            .await?;
        Ok(())
    }

    async fn pump_on(&self) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "pump", "on": true})).await?;
        Ok(())
    }

    async fn pump_off(&self) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "pump", "on": false})).await?;
        Ok(())
    }

    async fn get_state(&self) -> Result<DeviceState, StorzError> {
        let reply = self.roundtrip(&json!({"op": "state"})).await?;
        let payload = reply["payload"].clone();
        self.update_model(&payload["model"]);
        serde_json::from_value(payload)
            .map_err(|e| StorzError::Other(format!("bad daemon state: {e}")))
    }

    async fn subscribe_state(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = DeviceState> + Send>>, StorzError> {
        let mut stream = UnixStream::connect(&self.path).await.map_err(|e| {
            StorzError::Other(format!(
                "daemon socket {} unreachable: {e}",
                self.path.display()
            ))
        })?;
        stream
            .write_all(b"{\"op\":\"watch\"}\n")
            .await
            .map_err(|e| StorzError::Other(format!("socket write failed: {e}")))?;

        let lines = BufReader::new(stream).lines();
        let stream = futures::stream::unfold(lines, |mut lines| async move {
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        let Ok(ev) = serde_json::from_str::<Value>(&line) else {
                            continue;
                        };
                        if let Ok(state) =
                            serde_json::from_value::<DeviceState>(ev["payload"].clone())
                        {
                            return Some((state, lines));
                        }
                    }
                    _ => return None,
                }
            }
        });
        Ok(Box::pin(stream))
    }

    async fn get_settings(&self) -> Result<DeviceSettings, StorzError> {
        let reply = self.roundtrip(&json!({"op": "config"})).await?;
        serde_json::from_value(reply["config"].clone())
            .map_err(|e| StorzError::Other(format!("bad daemon config: {e}")))
    }

    async fn set_brightness(&self, value: u16) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "brightness", "value": value}))
            .await?;
        Ok(())
    }

    async fn set_vibration(&self, on: bool) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "vibration", "on": on}))
            .await?;
        Ok(())
    }

    async fn set_shutoff_time(&self, seconds: u16) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "shutoff", "seconds": seconds}))
            .await?;
        Ok(())
    }

    async fn set_temperature_unit(&self, celsius: bool) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "unit", "celsius": celsius}))
            .await?;
        Ok(())
    }

    async fn set_display_on_cooling(&self, on: bool) -> Result<(), StorzError> {
        self.roundtrip(&json!({"op": "display-on-cooling", "on": on}))
            .await?;
        Ok(())
    }

    async fn get_device_info(&self) -> Result<DeviceInfo, StorzError> {
        let reply = self.roundtrip(&json!({"op": "info"})).await?;
        serde_json::from_value(reply["info"].clone())
            .map_err(|e| StorzError::Other(format!("bad daemon info: {e}")))
    }

    fn device_model(&self) -> DeviceModel {
        self.model
            .read()
            .map(|g| *g)
            .unwrap_or(DeviceModel::VolcanoHybrid)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_display_and_serde_model_names() {
        assert_eq!(
            parse_model(&json!("Volcano Hybrid")),
            Some(DeviceModel::VolcanoHybrid)
        );
        assert_eq!(
            parse_model(&json!("VolcanoHybrid")),
            Some(DeviceModel::VolcanoHybrid)
        );
        assert_eq!(parse_model(&json!("Venty")), Some(DeviceModel::Venty));
        assert_eq!(parse_model(&json!("unknown")), None);
    }
}
