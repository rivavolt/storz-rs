//! Auto-reconnecting device handle.
//!
//! [`DeviceManager`] lazily establishes the BLE connection on first use and re-establishes it transparently when it drops, so long-lived processes (daemons, MCP servers) can treat the device as always-available.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use btleplug::api::{Central, CentralEvent, Manager as _, Peripheral as _};
use futures::StreamExt;
use tokio::sync::Mutex;
use tracing::info;

use btleplug::platform::{Adapter, Manager};

use crate::error::StorzError;
use crate::protocol::VaporizerControl;
use crate::{connect_with_timeout, discover_first};

/// Lazily-connected, auto-reconnecting handle to a vaporizer.
pub struct DeviceManager {
    adapter: Mutex<Option<Adapter>>,
    device: Mutex<Option<Arc<dyn VaporizerControl>>>,
    connected: Arc<AtomicBool>,
    filter: Option<String>,
    scan_timeout: Duration,
}

impl DeviceManager {
    /// `filter` narrows discovery by device name substring or BLE address.
    pub fn new(filter: Option<String>) -> Self {
        Self {
            device: Mutex::new(None),
            adapter: Mutex::new(None),
            connected: Arc::new(AtomicBool::new(false)),
            filter,
            scan_timeout: Duration::from_secs(20),
        }
    }

    /// Whether a BLE link is currently believed to be live (non-blocking).
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }

    pub fn with_scan_timeout(mut self, timeout: Duration) -> Self {
        self.scan_timeout = timeout;
        self
    }

    async fn adapter(&self) -> Result<Adapter, StorzError> {
        let mut guard = self.adapter.lock().await;
        if let Some(adapter) = guard.as_ref() {
            return Ok(adapter.clone());
        }

        let manager = Manager::new().await?;
        let adapter = manager
            .adapters()
            .await?
            .into_iter()
            .next()
            .ok_or(StorzError::DeviceNotFound)?;
        *guard = Some(adapter.clone());
        Ok(adapter)
    }

    /// Get the connected device, connecting or reconnecting as needed.
    pub async fn get(&self) -> Result<Arc<dyn VaporizerControl>, StorzError> {
        let mut guard = self.device.lock().await;

        if let Some(device) = guard.as_ref() {
            // A cheap read doubles as a liveness probe; on failure fall through to reconnect. Bounded, because a probe on a half-dead connection can hang while this holds the manager lock.
            let probe =
                tokio::time::timeout(Duration::from_secs(5), device.get_current_temperature())
                    .await;
            if matches!(probe, Ok(Ok(_))) {
                return Ok(device.clone());
            }
            info!("device unresponsive, reconnecting");
            self.connected.store(false, Ordering::Relaxed);
            *guard = None;
        }

        let adapter = self.adapter().await?;
        let peripheral =
            discover_first(&adapter, self.scan_timeout, self.filter.as_deref()).await?;
        let peripheral_id = peripheral.id();
        // The event stream is opened before connecting so a disconnect racing the handshake can't slip between.
        let mut events = adapter.events().await?;
        // Bounded for the same reason: a hung BLE connect must not wedge every caller behind the lock.
        let device: Arc<dyn VaporizerControl> =
            Arc::from(connect_with_timeout(peripheral, Duration::from_secs(20)).await?);

        // Relay the adapter's disconnect event into the device handle so its state streams terminate — BlueZ does not reliably end notification streams when the device powers itself off, but it does flip the Connected property, which surfaces here.
        {
            let device = device.clone();
            let connected = self.connected.clone();
            tokio::spawn(async move {
                while let Some(event) = events.next().await {
                    if let CentralEvent::DeviceDisconnected(id) = event {
                        if id == peripheral_id {
                            connected.store(false, Ordering::Relaxed);
                            device.mark_disconnected();
                            return;
                        }
                    }
                }
                // The event stream itself ending means the adapter is gone, which is a disconnect too.
                connected.store(false, Ordering::Relaxed);
                device.mark_disconnected();
            });
        }

        self.connected.store(true, Ordering::Relaxed);
        *guard = Some(device.clone());
        Ok(device)
    }
}
