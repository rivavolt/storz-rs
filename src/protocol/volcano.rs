use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use btleplug::api::{Characteristic, Peripheral as _, ValueNotification, WriteType};
use btleplug::platform::Peripheral;
use futures::Stream;
use futures::StreamExt;
use tokio::sync::{Mutex, broadcast, watch};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tracing::{debug, warn};

use crate::device::{
    DeviceInfo, DeviceModel, DeviceSettings, DeviceState, volcano_flags, volcano_vibration_flags,
};
use crate::error::StorzError;
use crate::protocol::VaporizerControl;
use crate::utils;
use crate::uuids::*;

const GATT_TIMEOUT: Duration = Duration::from_secs(10);
const STATE_CHANNEL_CAPACITY: usize = 64;

pub struct VolcanoHybrid {
    peripheral: Peripheral,
    state: Arc<Mutex<DeviceState>>,
    state_tx: broadcast::Sender<DeviceState>,
    // Flipped true when the BLE link dies or the handle is dropped so both the notification loop and subscriber streams terminate cleanly instead of hanging on a dead BlueZ D-Bus stream.
    closed_tx: Arc<watch::Sender<bool>>,
    closed_rx: watch::Receiver<bool>,
}

impl Drop for VolcanoHybrid {
    fn drop(&mut self) {
        let _ = self.closed_tx.send(true);
    }
}

async fn wait_closed(closed: &mut watch::Receiver<bool>) {
    while !*closed.borrow() {
        if closed.changed().await.is_err() {
            break;
        }
    }
}

impl VolcanoHybrid {
    pub async fn new(peripheral: Peripheral) -> Result<Self, StorzError> {
        // Open the notification stream before subscribing so notifications emitted on subscribe cannot be missed, and fail connect immediately if BlueZ refuses the stream.
        let stream = peripheral.notifications().await?;
        let (state_tx, _) = broadcast::channel(STATE_CHANNEL_CAPACITY);
        let (closed_tx, closed_rx) = watch::channel(false);
        let closed_tx = Arc::new(closed_tx);

        let device = Self {
            peripheral,
            state: Arc::new(Mutex::new(DeviceState::default())),
            state_tx,
            closed_tx,
            closed_rx,
        };

        device.init_notifications().await?;
        device.seed_initial_state().await?;
        device.spawn_notification_loop(stream);
        Ok(device)
    }

    async fn characteristic(&self, uuid: uuid::Uuid) -> Result<Characteristic, StorzError> {
        self.peripheral
            .characteristics()
            .into_iter()
            .find(|c| c.uuid == uuid)
            .ok_or_else(|| StorzError::ParseError(format!("Characteristic {uuid} not found")))
    }

    async fn read_char(&self, uuid: uuid::Uuid) -> Result<Vec<u8>, StorzError> {
        let ch = self.characteristic(uuid).await?;
        tokio::time::timeout(GATT_TIMEOUT, self.peripheral.read(&ch))
            .await
            .map_err(|_| StorzError::Timeout)?
            .map_err(Into::into)
    }

    async fn write_char(&self, uuid: uuid::Uuid, data: &[u8]) -> Result<(), StorzError> {
        let ch = self.characteristic(uuid).await?;
        tokio::time::timeout(
            GATT_TIMEOUT,
            self.peripheral.write(&ch, data, WriteType::WithResponse),
        )
        .await
        .map_err(|_| StorzError::Timeout)?
        .map_err(Into::into)
    }

    async fn subscribe_char(&self, uuid: uuid::Uuid) -> Result<(), StorzError> {
        let ch = self.characteristic(uuid).await?;
        tokio::time::timeout(GATT_TIMEOUT, self.peripheral.subscribe(&ch))
            .await
            .map_err(|_| StorzError::Timeout)?
            .map_err(Into::into)
    }

    async fn write_u8(&self, uuid: uuid::Uuid) -> Result<(), StorzError> {
        self.write_char(uuid, &[0x00]).await
    }

    async fn read_string(&self, uuid: uuid::Uuid) -> Result<String, StorzError> {
        let data = self.read_char(uuid).await?;
        String::from_utf8(data).map_err(|e| StorzError::ParseError(format!("Invalid UTF-8: {e}")))
    }

    async fn read_u16(&self, uuid: uuid::Uuid) -> Result<u16, StorzError> {
        let data = self.read_char(uuid).await?;
        utils::raw_to_u16(&data)
    }

    async fn init_notifications(&self) -> Result<(), StorzError> {
        self.subscribe_char(VOLCANO_ACTIVITY).await?;
        debug!("Subscribed to Volcano activity notifications");

        self.subscribe_char(VOLCANO_CURRENT_TEMP).await?;
        debug!("Subscribed to Volcano current temp notifications");

        self.subscribe_char(VOLCANO_TARGET_TEMP).await?;
        debug!("Subscribed to Volcano target temp notifications");

        if self.subscribe_char(VOLCANO_DISPLAY).await.is_ok() {
            debug!("Subscribed to Volcano display notifications");
        }

        if self.subscribe_char(VOLCANO_CURRENT_AUTO_OFF).await.is_ok() {
            debug!("Subscribed to Volcano current auto-off notifications");
        }

        Ok(())
    }

    async fn seed_initial_state(&self) -> Result<(), StorzError> {
        // The Volcano emits activity notifications only on transitions, so read the register explicitly on connect to avoid reporting an active heater as off after a reconnect.
        let activity = self.read_char(VOLCANO_ACTIVITY).await?;
        let current_temp = self.read_char(VOLCANO_CURRENT_TEMP).await.ok();
        let target_temp = self.read_char(VOLCANO_TARGET_TEMP).await.ok();
        let display = self.read_char(VOLCANO_DISPLAY).await.ok();

        let mut state = self.state.lock().await;
        apply_notification(&mut state, VOLCANO_ACTIVITY, &activity);
        if let Some(bytes) = current_temp {
            apply_notification(&mut state, VOLCANO_CURRENT_TEMP, &bytes);
        }
        if let Some(bytes) = target_temp {
            apply_notification(&mut state, VOLCANO_TARGET_TEMP, &bytes);
        }
        if let Some(bytes) = display {
            apply_notification(&mut state, VOLCANO_DISPLAY, &bytes);
        }
        Ok(())
    }

    fn spawn_notification_loop(
        &self,
        mut stream: Pin<Box<dyn Stream<Item = ValueNotification> + Send>>,
    ) {
        let state = self.state.clone();
        let state_tx = self.state_tx.clone();
        let closed_tx = self.closed_tx.clone();
        let mut closed_rx = self.closed_rx.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = wait_closed(&mut closed_rx) => break,
                    item = stream.next() => match item {
                        Some(data) => {
                            debug!(
                                "Volcano Hybrid raw notification uuid={} bytes={:02X?}",
                                data.uuid, data.value
                            );
                            let mut guard = state.lock().await;
                            if apply_notification(&mut guard, data.uuid, &data.value) {
                                let _ = state_tx.send(guard.clone());
                            }
                        }
                        None => {
                            warn!("Volcano Hybrid notification stream ended");
                            let _ = closed_tx.send(true);
                            break;
                        }
                    }
                }
            }
        });
    }
}

fn apply_notification(state: &mut DeviceState, uuid: uuid::Uuid, data: &[u8]) -> bool {
    let mut next = state.clone();

    match uuid {
        VOLCANO_ACTIVITY if data.len() >= 2 => {
            let flags = u16::from_le_bytes([data[0], data[1]]);
            next.raw_activity = Some(flags as u32);
            next.heater_on = (flags & volcano_flags::HEATER_ENABLED) != 0;
            next.pump_on = (flags & volcano_flags::PUMP_ENABLED) != 0;
            next.fan_on = (flags & volcano_flags::FAN_ENABLED) != 0;
        }
        VOLCANO_CURRENT_TEMP => {
            if let Ok(temp) = utils::raw_to_celsius_u16(data) {
                next.current_temp = Some(temp);
            }
        }
        VOLCANO_TARGET_TEMP => {
            // Target notifications are nominally 4 bytes but 2-byte payloads have been observed; accept both.
            if let Ok(temp) =
                utils::raw_to_celsius_u32(data).or_else(|_| utils::raw_to_celsius_u16(data))
            {
                next.target_temp = Some(temp);
            }
        }
        VOLCANO_DISPLAY if data.len() >= 2 => {
            let flags = u16::from_le_bytes([data[0], data[1]]);
            let mut settings = next.settings.take().unwrap_or_default();
            // FAHRENHEIT_ENA (0x0200): if NOT set, celsius.
            settings.is_celsius = (flags & volcano_flags::FAHRENHEIT_ENA) == 0;
            settings.display_on_cooling = (flags & volcano_flags::DISPLAY_ON_COOLING) != 0;
            settings.raw_display = Some(flags);
            next.settings = Some(settings);
            debug!(
                "Volcano display flags: 0x{flags:04X} (celsius={})",
                (flags & volcano_flags::FAHRENHEIT_ENA) == 0
            );
        }
        VOLCANO_CURRENT_AUTO_OFF if data.len() >= 2 => {
            let value = u16::from_le_bytes([data[0], data[1]]);
            let mut settings = next.settings.take().unwrap_or_default();
            settings.auto_shutdown_seconds = Some(value);
            next.settings = Some(settings);
            debug!("Volcano current auto-off: {value}s");
        }
        _ => {
            debug!(
                "Volcano Hybrid unhandled notification uuid={} len={}",
                uuid,
                data.len()
            );
            return false;
        }
    }

    if next != *state {
        *state = next;
        true
    } else {
        false
    }
}

#[async_trait]
impl VaporizerControl for VolcanoHybrid {
    async fn get_current_temperature(&self) -> Result<f32, StorzError> {
        let data = self.read_char(VOLCANO_CURRENT_TEMP).await?;
        utils::raw_to_celsius_u16(&data)
    }

    async fn get_target_temperature(&self) -> Result<f32, StorzError> {
        let data = self.read_char(VOLCANO_TARGET_TEMP).await?;
        utils::raw_to_celsius_u32(&data)
    }

    async fn set_target_temperature(&self, celsius: f32) -> Result<(), StorzError> {
        let raw = utils::celsius_to_raw_u32(celsius)?;
        self.write_char(VOLCANO_TARGET_TEMP, &raw).await?;
        // The device doesn't reliably notify remotely-written targets, so reflect the acknowledged write in the cached state directly.
        {
            let mut state = self.state.lock().await;
            if state.target_temp != Some(celsius) {
                state.target_temp = Some(celsius);
                let _ = self.state_tx.send(state.clone());
            }
        }
        debug!("Volcano target temp set to {celsius}°C");
        Ok(())
    }

    async fn heater_on(&self) -> Result<(), StorzError> {
        self.write_u8(VOLCANO_HEATER_ON).await?;
        debug!("Volcano heater ON");
        Ok(())
    }

    async fn heater_off(&self) -> Result<(), StorzError> {
        self.write_u8(VOLCANO_HEATER_OFF).await?;
        debug!("Volcano heater OFF");
        Ok(())
    }

    async fn pump_on(&self) -> Result<(), StorzError> {
        self.write_u8(VOLCANO_PUMP_ON).await?;
        debug!("Volcano pump ON");
        Ok(())
    }

    async fn pump_off(&self) -> Result<(), StorzError> {
        self.write_u8(VOLCANO_PUMP_OFF).await?;
        debug!("Volcano pump OFF");
        Ok(())
    }

    async fn get_state(&self) -> Result<DeviceState, StorzError> {
        let state = self.state.lock().await;
        Ok(state.clone())
    }

    async fn subscribe_state(
        &self,
    ) -> Result<Pin<Box<dyn Stream<Item = DeviceState> + Send>>, StorzError> {
        let rx = self.state_tx.subscribe();
        let state = self.state.clone();
        let mut closed = self.closed_rx.clone();
        let updates = BroadcastStream::new(rx).then(move |res| {
            let state = state.clone();
            async move {
                match res {
                    Ok(snapshot) => snapshot,
                    // A lagged receiver jumps to the latest snapshot so it never stays stuck on a stale heater or pump flag.
                    Err(BroadcastStreamRecvError::Lagged(_)) => state.lock().await.clone(),
                }
            }
        });
        Ok(Box::pin(updates.take_until(async move {
            wait_closed(&mut closed).await;
        })))
    }

    async fn get_settings(&self) -> Result<DeviceSettings, StorzError> {
        // Written as a mask alone to set a flag and 0x10000|mask to clear it, so a set bit is a feature that is on — except FAHRENHEIT_ENA, which names Fahrenheit and so reads inverted for Celsius.
        let display = self.read_u16(VOLCANO_DISPLAY).await?;
        let vibration = self.read_u16(VOLCANO_VIBRATION).await.ok();
        Ok(DeviceSettings {
            is_celsius: (display & volcano_flags::FAHRENHEIT_ENA) == 0,
            display_on_cooling: (display & volcano_flags::DISPLAY_ON_COOLING) != 0,
            // On a Volcano the setpoint-reached alert has no vibration motor to run, so the device pulses the pump instead.
            vibration: vibration
                .is_some_and(|v| (v & volcano_vibration_flags::VIBRATION as u16) != 0),
            brightness: self.read_u16(VOLCANO_BRIGHTNESS).await.ok(),
            shutoff_seconds: self.read_u16(VOLCANO_SHUTOFF_TIME).await.ok(),
            raw_display: Some(display),
            raw_vibration: vibration,
            ..Default::default()
        })
    }

    async fn set_brightness(&self, value: u16) -> Result<(), StorzError> {
        let raw = value.to_le_bytes();
        self.write_char(VOLCANO_BRIGHTNESS, &raw).await?;
        debug!("Volcano brightness set to {value}");
        Ok(())
    }

    async fn set_vibration(&self, on: bool) -> Result<(), StorzError> {
        let raw: u32 = if on {
            volcano_vibration_flags::VIBRATION
        } else {
            0x10000 + volcano_vibration_flags::VIBRATION
        };
        self.write_char(VOLCANO_VIBRATION, &raw.to_le_bytes())
            .await?;
        debug!("Volcano vibration set to {on}");
        Ok(())
    }

    async fn get_device_info(&self) -> Result<DeviceInfo, StorzError> {
        let serial_number = self.read_string(VOLCANO_SERIAL_NUMBER).await.ok();
        let firmware_version = self.read_string(VOLCANO_FIRMWARE_VERSION).await.ok();
        let firmware_ble_version = self.read_string(VOLCANO_FIRMWARE_BLE_VERSION).await.ok();
        let hours_of_heating = self.read_u16(VOLCANO_HOURS_OF_HEATING).await.ok();
        let minutes_of_heating = self.read_u16(VOLCANO_MINUTES_OF_HEATING).await.ok();

        Ok(DeviceInfo {
            serial_number,
            firmware_version,
            firmware_ble_version,
            hours_of_heating,
            minutes_of_heating,
            ..Default::default()
        })
    }

    async fn set_shutoff_time(&self, seconds: u16) -> Result<(), StorzError> {
        let raw = seconds.to_le_bytes();
        self.write_char(VOLCANO_SHUTOFF_TIME, &raw).await?;
        debug!("Volcano shutoff time set to {seconds}s");
        Ok(())
    }

    async fn set_temperature_unit(&self, celsius: bool) -> Result<(), StorzError> {
        // Register-mask write: low 16 bits select the FAHRENHEIT_ENA flag, bit 16 clears instead of sets, so celsius=true clears the flag.
        let raw: u32 = if celsius {
            0x10000 + volcano_flags::FAHRENHEIT_ENA as u32
        } else {
            volcano_flags::FAHRENHEIT_ENA as u32
        };
        self.write_char(VOLCANO_DISPLAY, &raw.to_le_bytes()).await?;
        debug!("Volcano temperature unit set to celsius={celsius}");
        Ok(())
    }

    async fn set_display_on_cooling(&self, on: bool) -> Result<(), StorzError> {
        let raw: u32 = if on {
            volcano_flags::DISPLAY_ON_COOLING as u32
        } else {
            0x10000 + volcano_flags::DISPLAY_ON_COOLING as u32
        };
        self.write_char(VOLCANO_DISPLAY, &raw.to_le_bytes()).await?;
        debug!("Volcano display-on-cooling set to {on}");
        Ok(())
    }

    fn mark_disconnected(&self) {
        if !*self.closed_tx.borrow() && !self.closed_tx.send_replace(true) {
            warn!("Volcano Hybrid link lost; closing state streams");
        }
    }

    fn device_model(&self) -> DeviceModel {
        DeviceModel::VolcanoHybrid
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_notification_updates_and_deduplicates() {
        let mut state = DeviceState::default();
        assert!(apply_notification(
            &mut state,
            VOLCANO_ACTIVITY,
            &[0x00, 0x00, 0x00, 0x00]
        ));
        assert_eq!(state.raw_activity, Some(0));
        assert!(!state.heater_on);
        assert!(!apply_notification(
            &mut state,
            VOLCANO_ACTIVITY,
            &[0x00, 0x00, 0x00, 0x00]
        ));

        let flags = (volcano_flags::HEATER_ENABLED | volcano_flags::PUMP_ENABLED).to_le_bytes();
        assert!(apply_notification(&mut state, VOLCANO_ACTIVITY, &flags));
        assert!(state.heater_on);
        assert!(state.pump_on);
        assert!(!state.fan_on);
        assert!(!apply_notification(&mut state, VOLCANO_ACTIVITY, &flags));

        let temp = 1850u32.to_le_bytes();
        assert!(apply_notification(&mut state, VOLCANO_CURRENT_TEMP, &temp));
        assert_eq!(state.current_temp, Some(185.0));
        assert!(!apply_notification(&mut state, VOLCANO_CURRENT_TEMP, &temp));

        assert!(!apply_notification(&mut state, VOLCANO_ACTIVITY, &[0x20]));
    }
}
