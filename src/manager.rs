//! Auto-reconnecting device handle.
//!
//! [`DeviceManager`] lazily establishes the BLE connection on first use and re-establishes it transparently when it drops, so long-lived processes (daemons, MCP servers) can treat the device as always-available.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

#[cfg(not(target_os = "linux"))]
use btleplug::api::{Central, CentralEvent, CentralState};
use btleplug::api::{Manager as _, Peripheral as _};
use btleplug::platform::{Adapter, Manager};
#[cfg(not(target_os = "linux"))]
use futures::StreamExt;
use tokio::sync::{Mutex, oneshot};
use tracing::{info, warn};

use crate::error::StorzError;
use crate::protocol::VaporizerControl;
use crate::{connect_with_timeout, discover_first};

struct ActiveDevice {
    id: u64,
    device: Arc<dyn VaporizerControl>,
    _cancel_watch: oneshot::Sender<()>,
}

/// Lazily-connected, auto-reconnecting handle to a vaporizer.
pub struct DeviceManager {
    // Cache the btleplug Manager rather than an Adapter: on Linux each Manager::new() spawns a detached D-Bus reactor task holding a strong connection Arc, while manager.adapters() queries live adapters over that single connection so re-enumerated controllers are picked up.
    manager: Mutex<Option<Manager>>,
    #[cfg(target_os = "linux")]
    bus: Mutex<Option<linux_watch::SystemBus>>,
    device: Arc<Mutex<Option<ActiveDevice>>>,
    connected: Arc<AtomicBool>,
    next_id: AtomicU64,
    filter: Option<String>,
    scan_timeout: Duration,
}

impl DeviceManager {
    /// `filter` narrows discovery by device name substring or BLE address.
    pub fn new(filter: Option<String>) -> Self {
        Self {
            manager: Mutex::new(None),
            #[cfg(target_os = "linux")]
            bus: Mutex::new(None),
            device: Arc::new(Mutex::new(None)),
            connected: Arc::new(AtomicBool::new(false)),
            next_id: AtomicU64::new(1),
            filter,
            scan_timeout: Duration::from_secs(20),
        }
    }

    /// Whether a BLE link is currently believed to be live (non-blocking).
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Acquire)
    }

    pub fn with_scan_timeout(mut self, timeout: Duration) -> Self {
        self.scan_timeout = timeout;
        self
    }

    async fn adapter(&self) -> Result<Adapter, StorzError> {
        let mut guard = self.manager.lock().await;
        if guard.is_none() {
            *guard = Some(Manager::new().await?);
        }
        let adapters = guard
            .as_ref()
            .expect("manager initialized")
            .adapters()
            .await?;
        adapters
            .into_iter()
            .next()
            .ok_or(StorzError::DeviceNotFound)
    }

    #[cfg(target_os = "linux")]
    async fn system_bus(
        &self,
    ) -> Result<
        (
            Arc<dbus::nonblock::SyncConnection>,
            tokio::sync::watch::Receiver<bool>,
        ),
        StorzError,
    > {
        let mut guard = self.bus.lock().await;
        if let Some(bus) = guard.as_ref() {
            if !bus.is_closed() {
                return Ok(bus.handle());
            }
            // If the system bus dropped, btleplug's cached BluetoothSession lost its socket too.
            *self.manager.lock().await = None;
        }
        let bus = linux_watch::SystemBus::connect()?;
        let handle = bus.handle();
        *guard = Some(bus);
        Ok(handle)
    }

    /// Drop the cached handle and terminate its state streams when a caller observes a link failure on it.
    pub async fn invalidate(&self, device: &Arc<dyn VaporizerControl>) {
        device.mark_disconnected();
        let mut guard = self.device.lock().await;
        let same = guard.as_ref().is_some_and(|slot| {
            std::ptr::eq(
                Arc::as_ptr(&slot.device) as *const (),
                Arc::as_ptr(device) as *const (),
            )
        });
        if same {
            guard.take();
            self.connected.store(false, Ordering::Release);
        }
    }

    /// Get the connected device, connecting or reconnecting as needed.
    pub async fn get(&self) -> Result<Arc<dyn VaporizerControl>, StorzError> {
        let mut guard = self.device.lock().await;

        if let Some(slot) = guard.as_ref() {
            // A cheap read doubles as a liveness probe; bounded because a probe on a half-dead connection can hang while this holds the manager lock.
            let probe = tokio::time::timeout(
                Duration::from_secs(5),
                slot.device.get_current_temperature(),
            )
            .await;
            if matches!(probe, Ok(Ok(_))) {
                return Ok(slot.device.clone());
            }
            info!("device unresponsive, reconnecting");
            self.connected.store(false, Ordering::Release);
            if let Some(stale) = guard.take() {
                stale.device.mark_disconnected();
            }
        }

        #[cfg(target_os = "linux")]
        let (bus_conn, bus_closed) = self.system_bus().await?;

        let adapter = self.adapter().await?;
        let peripheral =
            discover_first(&adapter, self.scan_timeout, self.filter.as_deref()).await?;
        let peripheral_id = peripheral.id();

        // Register the disconnect watcher before connecting so a disconnect racing the handshake cannot slip between.
        #[cfg(target_os = "linux")]
        let mut watch =
            linux_watch::DisconnectWatch::start(bus_conn, bus_closed, &peripheral_id.to_string())
                .await?;

        #[cfg(not(target_os = "linux"))]
        let mut events = adapter.events().await?;

        let device: Arc<dyn VaporizerControl> =
            Arc::from(connect_with_timeout(peripheral.clone(), Duration::from_secs(20)).await?);

        #[cfg(target_os = "linux")]
        {
            // Discard signals emitted while connecting, then verify Connected=true so any disconnect after this point is guaranteed to arrive in the watcher.
            watch.drain_buffered();
            let still_connected = matches!(
                tokio::time::timeout(Duration::from_secs(5), peripheral.is_connected()).await,
                Ok(Ok(true))
            );
            if !still_connected {
                device.mark_disconnected();
                watch.cleanup().await;
                return Err(StorzError::NotConnected);
            }
        }

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (cancel_tx, mut cancel_rx) = oneshot::channel();
        let slot_arc = self.device.clone();
        let connected = self.connected.clone();
        let watched_device = device.clone();

        #[cfg(target_os = "linux")]
        tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = &mut cancel_rx => {}
                reason = watch.next_disconnect() => {
                    warn!("BLE link lost ({reason})");
                    mark_slot_disconnected(&slot_arc, &connected, id, &watched_device).await;
                }
            }
            watch.cleanup().await;
        });

        #[cfg(not(target_os = "linux"))]
        tokio::spawn(async move {
            let reason = loop {
                tokio::select! {
                    biased;
                    _ = &mut cancel_rx => return,
                    event = events.next() => match event {
                        Some(CentralEvent::DeviceDisconnected(ev_id)) if ev_id == peripheral_id => {
                            break "adapter disconnect event";
                        }
                        Some(CentralEvent::StateUpdate(CentralState::PoweredOff)) => {
                            break "adapter powered off";
                        }
                        Some(_) => {}
                        None => break "adapter event stream ended",
                    }
                }
            };
            warn!("BLE link lost ({reason})");
            mark_slot_disconnected(&slot_arc, &connected, id, &watched_device).await;
        });

        self.connected.store(true, Ordering::Release);
        *guard = Some(ActiveDevice {
            id,
            device: device.clone(),
            _cancel_watch: cancel_tx,
        });
        Ok(device)
    }
}

async fn mark_slot_disconnected(
    slot_arc: &Mutex<Option<ActiveDevice>>,
    connected: &AtomicBool,
    id: u64,
    device: &Arc<dyn VaporizerControl>,
) {
    device.mark_disconnected();
    let mut guard = slot_arc.lock().await;
    if guard.take_if(|slot| slot.id == id).is_some() {
        connected.store(false, Ordering::Release);
    }
}

#[cfg(target_os = "linux")]
mod linux_watch {
    use std::sync::Arc;

    use dbus::Message;
    use dbus::arg::prop_cast;
    use dbus::message::{MatchRule, SignalArgs};
    use dbus::nonblock::stdintf::org_freedesktop_dbus::{
        ObjectManagerInterfacesRemoved, PropertiesPropertiesChanged,
    };
    use dbus::nonblock::{MsgMatch, SyncConnection};
    use dbus::strings::{BusName, Path};
    use tokio::sync::{mpsc, watch};
    use tracing::warn;

    use crate::error::StorzError;

    const BLUEZ_BUS: &str = "org.bluez";
    const BLUEZ_ADAPTER_IFACE: &str = "org.bluez.Adapter1";
    const BLUEZ_DEVICE_IFACE: &str = "org.bluez.Device1";
    const DBUS_BUS: &str = "org.freedesktop.DBus";
    const LOGIN_BUS: &str = "org.freedesktop.login1";
    const LOGIN_PATH: &str = "/org/freedesktop/login1";
    const LOGIN_IFACE: &str = "org.freedesktop.login1.Manager";

    pub(super) struct SystemBus {
        conn: Arc<SyncConnection>,
        closed_rx: watch::Receiver<bool>,
        io_task: tokio::task::JoinHandle<()>,
    }

    impl Drop for SystemBus {
        fn drop(&mut self) {
            self.io_task.abort();
        }
    }

    impl SystemBus {
        pub(super) fn connect() -> Result<Self, StorzError> {
            let (resource, conn) = dbus_tokio::connection::new_system_sync()
                .map_err(|e| StorzError::Other(format!("system D-Bus connect failed: {e}")))?;
            conn.set_signal_match_mode(true);
            let (closed_tx, closed_rx) = watch::channel(false);
            let io_task = tokio::spawn(async move {
                let err = resource.await;
                warn!("system D-Bus connection lost: {err}");
                let _ = closed_tx.send(true);
            });
            Ok(Self {
                conn,
                closed_rx,
                io_task,
            })
        }

        pub(super) fn is_closed(&self) -> bool {
            *self.closed_rx.borrow()
        }

        pub(super) fn handle(&self) -> (Arc<SyncConnection>, watch::Receiver<bool>) {
            (self.conn.clone(), self.closed_rx.clone())
        }
    }

    /// Watches system D-Bus directly for link loss that bluez-async/btleplug omit or drop during teardown: InterfacesRemoved (adapter/device removal on suspend or USB reset), Device1.Connected=false without a follow-up GetManagedObjects lookup, Device1.Disconnected, Adapter1.Powered=false, org.bluez NameOwnerChanged, and logind PrepareForSleep.
    pub(super) struct DisconnectWatch {
        conn: Arc<SyncConnection>,
        bus_closed: watch::Receiver<bool>,
        // Hold the MsgMatch handles, not only their tokens: SyncConnection retains only a Weak<MatchInner>, so dropping a MsgMatch destroys its callback and closes tx immediately.
        matches: Vec<MsgMatch>,
        rx: mpsc::UnboundedReceiver<String>,
    }

    impl Drop for DisconnectWatch {
        fn drop(&mut self) {
            if self.matches.is_empty() {
                return;
            }
            let conn = self.conn.clone();
            let matches = std::mem::take(&mut self.matches);
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    for matched in matches {
                        let _ = conn.remove_match(matched.token()).await;
                    }
                });
            }
        }
    }

    impl DisconnectWatch {
        pub(super) async fn start(
            conn: Arc<SyncConnection>,
            bus_closed: watch::Receiver<bool>,
            peripheral_id: &str,
        ) -> Result<Self, StorzError> {
            let (adapter_path, device_path) =
                bluez_paths_from_id(peripheral_id).ok_or_else(|| {
                    StorzError::Other(format!("unexpected BlueZ peripheral id: {peripheral_id}"))
                })?;
            let adapter_dbus = Path::new(adapter_path.as_str())
                .map_err(|e| StorzError::Other(format!("invalid BlueZ adapter path: {e}")))?;
            let device_dbus = Path::new(device_path.as_str())
                .map_err(|e| StorzError::Other(format!("invalid BlueZ device path: {e}")))?;
            let bluez_bus = BusName::from(BLUEZ_BUS);

            let rules = vec![
                ObjectManagerInterfacesRemoved::match_rule(Some(&bluez_bus), None).static_clone(),
                PropertiesPropertiesChanged::match_rule(Some(&bluez_bus), Some(&device_dbus))
                    .static_clone(),
                MatchRule::new_signal(BLUEZ_DEVICE_IFACE, "Disconnected")
                    .with_sender(BLUEZ_BUS)
                    .with_path(device_path.clone())
                    .static_clone(),
                PropertiesPropertiesChanged::match_rule(Some(&bluez_bus), Some(&adapter_dbus))
                    .static_clone(),
                MatchRule::new_signal(DBUS_BUS, "NameOwnerChanged")
                    .with_sender(DBUS_BUS)
                    .static_clone(),
                MatchRule::new_signal(LOGIN_IFACE, "PrepareForSleep")
                    .with_sender(LOGIN_BUS)
                    .with_path(LOGIN_PATH)
                    .static_clone(),
            ];

            let (tx, rx) = mpsc::unbounded_channel();
            let mut this = Self {
                conn: conn.clone(),
                bus_closed,
                matches: Vec::with_capacity(rules.len()),
                rx,
            };

            let adapter_path = Arc::new(adapter_path);
            let device_path = Arc::new(device_path);
            for rule in rules {
                let msg_match = conn
                    .add_match(rule)
                    .await
                    .map_err(|e| StorzError::Other(format!("D-Bus add_match failed: {e}")))?;
                let tx = tx.clone();
                let adapter_path = adapter_path.clone();
                let device_path = device_path.clone();
                let matched = msg_match.msg_cb(move |msg| {
                    if let Some(reason) = disconnect_reason(&msg, &adapter_path, &device_path) {
                        let _ = tx.send(reason);
                    }
                    true
                });
                this.matches.push(matched);
            }

            Ok(this)
        }

        pub(super) fn drain_buffered(&mut self) {
            while self.rx.try_recv().is_ok() {}
        }

        pub(super) async fn next_disconnect(&mut self) -> String {
            loop {
                if *self.bus_closed.borrow() {
                    return "system D-Bus closed".into();
                }
                tokio::select! {
                    biased;
                    changed = self.bus_closed.changed() => {
                        if changed.is_err() || *self.bus_closed.borrow() {
                            return "system D-Bus closed".into();
                        }
                    }
                    reason = self.rx.recv() => {
                        return reason.unwrap_or_else(|| "disconnect watcher closed".into());
                    }
                }
            }
        }

        pub(super) async fn cleanup(mut self) {
            for matched in std::mem::take(&mut self.matches) {
                let _ = self.conn.remove_match(matched.token()).await;
            }
        }
    }

    pub(super) fn bluez_paths_from_id(id: &str) -> Option<(String, String)> {
        let rel = id.strip_prefix("/org/bluez/").unwrap_or(id);
        let (adapter, rest) = rel.split_once('/')?;
        if adapter.is_empty() || rest.is_empty() {
            return None;
        }
        Some((format!("/org/bluez/{adapter}"), format!("/org/bluez/{rel}")))
    }

    pub(super) fn disconnect_reason(
        msg: &Message,
        adapter_path: &str,
        device_path: &str,
    ) -> Option<String> {
        if let Some(removed) = ObjectManagerInterfacesRemoved::from_message(msg) {
            let path: &str = &removed.object;
            if path == device_path && removed.interfaces.iter().any(|i| i == BLUEZ_DEVICE_IFACE) {
                return Some(format!("device removed: {path}"));
            }
            if path == adapter_path && removed.interfaces.iter().any(|i| i == BLUEZ_ADAPTER_IFACE) {
                return Some(format!("adapter removed: {path}"));
            }
            return None;
        }

        if let Some(changed) = PropertiesPropertiesChanged::from_message(msg) {
            let path = msg.path()?;
            let path: &str = &path;
            if path == device_path
                && changed.interface_name == BLUEZ_DEVICE_IFACE
                && prop_cast::<bool>(&changed.changed_properties, "Connected") == Some(&false)
            {
                return Some("Device1.Connected=false".into());
            }
            if path == adapter_path
                && changed.interface_name == BLUEZ_ADAPTER_IFACE
                && prop_cast::<bool>(&changed.changed_properties, "Powered") == Some(&false)
            {
                return Some("Adapter1.Powered=false".into());
            }
            return None;
        }

        let iface = msg.interface()?;
        let member = msg.member()?;
        let iface: &str = &iface;
        let member: &str = &member;
        if iface == DBUS_BUS && member == "NameOwnerChanged" {
            if let (Some(name), Some(old_owner), Some(new_owner)) =
                msg.get3::<String, String, String>()
            {
                if name == BLUEZ_BUS && old_owner != new_owner {
                    return Some(format!(
                        "org.bluez owner changed ({old_owner} -> {new_owner})"
                    ));
                }
            }
            return None;
        }

        if iface == BLUEZ_DEVICE_IFACE
            && member == "Disconnected"
            && msg.path().is_some_and(|p| &*p == device_path)
        {
            if let (Some(reason), detail) = msg.get2::<String, String>() {
                if let Some(detail) = detail.filter(|d| !d.is_empty()) {
                    return Some(format!("Device1.Disconnected: {reason} ({detail})"));
                }
                return Some(format!("Device1.Disconnected: {reason}"));
            }
            return Some("Device1.Disconnected".into());
        }

        if iface == LOGIN_IFACE && member == "PrepareForSleep" {
            let starting = msg.get1::<bool>().unwrap_or(false);
            return Some(if starting {
                "system suspending".into()
            } else {
                "system resumed".into()
            });
        }

        None
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use dbus::arg::{PropMap, Variant};
        use std::collections::HashMap;

        const ADAPTER: &str = "/org/bluez/hci0";
        const DEVICE: &str = "/org/bluez/hci0/dev_CC_1E_79_49_ED_47";

        #[test]
        fn parses_bluez_paths() {
            assert_eq!(
                bluez_paths_from_id("hci0/dev_CC_1E_79_49_ED_47"),
                Some((ADAPTER.into(), DEVICE.into()))
            );
            assert_eq!(
                bluez_paths_from_id("/org/bluez/hci1/dev_AA_BB"),
                Some(("/org/bluez/hci1".into(), "/org/bluez/hci1/dev_AA_BB".into()))
            );
            assert_eq!(bluez_paths_from_id("hci0"), None);
            assert_eq!(bluez_paths_from_id("/dev_AA"), None);
            assert_eq!(bluez_paths_from_id("hci0/"), None);
        }

        #[test]
        fn matches_disconnect_signals_and_ignores_unrelated() {
            let mut props: PropMap = HashMap::new();
            props.insert("Connected".into(), Variant(Box::new(false)));
            let msg = PropertiesPropertiesChanged {
                interface_name: BLUEZ_DEVICE_IFACE.into(),
                changed_properties: props,
                invalidated_properties: vec![],
            }
            .to_emit_message(&Path::from(DEVICE));
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let mut props: PropMap = HashMap::new();
            props.insert("Connected".into(), Variant(Box::new(true)));
            let msg = PropertiesPropertiesChanged {
                interface_name: BLUEZ_DEVICE_IFACE.into(),
                changed_properties: props,
                invalidated_properties: vec![],
            }
            .to_emit_message(&Path::from(DEVICE));
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_none());

            let mut props: PropMap = HashMap::new();
            props.insert("Powered".into(), Variant(Box::new(false)));
            let msg = PropertiesPropertiesChanged {
                interface_name: BLUEZ_ADAPTER_IFACE.into(),
                changed_properties: props,
                invalidated_properties: vec![],
            }
            .to_emit_message(&Path::from(ADAPTER));
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let msg = ObjectManagerInterfacesRemoved {
                object: Path::from(ADAPTER),
                interfaces: vec![BLUEZ_ADAPTER_IFACE.into()],
            }
            .to_emit_message(&Path::from("/"));
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let msg = ObjectManagerInterfacesRemoved {
                object: Path::from("/org/bluez/hci0/dev_OTHER"),
                interfaces: vec![BLUEZ_DEVICE_IFACE.into()],
            }
            .to_emit_message(&Path::from("/"));
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_none());

            let msg = Message::new_signal("/org/freedesktop/DBus", DBUS_BUS, "NameOwnerChanged")
                .unwrap()
                .append3(BLUEZ_BUS, ":1.1", ":1.2");
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let msg = Message::new_signal("/org/freedesktop/DBus", DBUS_BUS, "NameOwnerChanged")
                .unwrap()
                .append3("org.example.Other", ":1.1", "");
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_none());

            let msg = Message::new_signal(LOGIN_PATH, LOGIN_IFACE, "PrepareForSleep")
                .unwrap()
                .append1(true);
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let msg = Message::new_signal(LOGIN_PATH, LOGIN_IFACE, "PrepareForSleep")
                .unwrap()
                .append1(false);
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());

            let msg = Message::new_signal(DEVICE, BLUEZ_DEVICE_IFACE, "Disconnected")
                .unwrap()
                .append2("org.bluez.Reason.Timeout", "Connection Timeout");
            assert!(disconnect_reason(&msg, ADAPTER, DEVICE).is_some());
        }

        #[tokio::test]
        async fn disconnect_watch_keeps_callbacks_alive() {
            let Ok(bus) = SystemBus::connect() else {
                return;
            };
            let (conn, closed) = bus.handle();
            let mut watch = DisconnectWatch::start(conn, closed, "hci0/dev_CC_1E_79_49_ED_47")
                .await
                .expect("DisconnectWatch::start");
            let early = tokio::time::timeout(
                std::time::Duration::from_millis(150),
                watch.next_disconnect(),
            )
            .await;
            assert!(
                early.is_err(),
                "watcher closed or fired without a disconnect signal: {early:?}"
            );
            watch.cleanup().await;
        }
    }
}
