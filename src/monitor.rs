use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use cosmic::iced::{
    futures::{SinkExt, Stream, channel::mpsc::Sender},
    stream,
};
use ddc_hi::{Ddc, Display};

use crate::app::AppMsg;

const BRIGHTNESS_CODE: u8 = 0x10;

const FIRST_RETRY_DELAY: Duration = Duration::from_secs(2);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(60);
const MAX_RETRY_ATTEMPTS: u32 = 8;

pub type DisplayId = String;
pub type ScreenBrightness = u16;

#[derive(Debug, Clone)]
pub struct MonitorInfo {
    pub name: String,
    /// `None` when the monitor did not answer the brightness query.
    pub brightness: Option<u16>,
}

#[derive(Debug, Clone)]
pub enum EventToSub {
    /// Refresh brightness values using the cached display handles.
    RefreshBrightness,
    /// Re-enumerate connected displays and replace the cached display handles.
    RescanDisplays,
    Set(DisplayId, ScreenBrightness),
}

struct CachedDisplay {
    display: Arc<Mutex<Display>>,
    responding: bool,
}

type Displays = HashMap<DisplayId, CachedDisplay>;

struct RetrySchedule {
    attempts: u32,
    delay: Duration,
}

impl RetrySchedule {
    fn new() -> Self {
        Self {
            attempts: 0,
            delay: FIRST_RETRY_DELAY,
        }
    }

    fn exhausted(&self) -> bool {
        self.attempts >= MAX_RETRY_ATTEMPTS
    }

    fn advance(&mut self) {
        self.attempts += 1;
        self.delay = (self.delay * 2).min(MAX_RETRY_DELAY);
    }
}

enum RescanReason {
    Requested,
    DisplaysMissing,
}

pub fn sub() -> impl Stream<Item = AppMsg> {
    stream::channel(100, |mut output: Sender<AppMsg>| async move {
        let (tx, mut rx) = tokio::sync::watch::channel(EventToSub::RefreshBrightness);
        rx.mark_unchanged();

        let mut retry = RetrySchedule::new();

        loop {
            let (mut displays, infos) = scan().await;

            output
                .send(AppMsg::SubscriptionReady((infos, tx.clone())))
                .await
                .unwrap();

            if let RescanReason::Requested =
                serve(&mut displays, &mut rx, &mut output, &mut retry).await
            {
                retry = RetrySchedule::new();
            }
        }
    })
}

async fn scan() -> (Displays, HashMap<DisplayId, MonitorInfo>) {
    debug!("start enumerate");

    let enumerated = tokio::task::spawn_blocking(|| {
        Display::enumerate()
            .into_iter()
            .map(|mut display| {
                let brightness = read_brightness(&mut display);
                (display, brightness)
            })
            .collect::<Vec<_>>()
    })
    .await
    .unwrap();

    let mut displays = HashMap::new();
    let mut infos = HashMap::new();

    for (display, brightness) in enumerated {
        let id = display.info.id.clone();
        infos.insert(
            id.clone(),
            MonitorInfo {
                name: display
                    .info
                    .model_name
                    .as_deref()
                    .unwrap_or_default()
                    .trim_end_matches('\0')
                    .to_owned(),
                brightness,
            },
        );
        displays.insert(
            id,
            CachedDisplay {
                display: Arc::new(Mutex::new(display)),
                responding: brightness.is_some(),
            },
        );
    }

    debug!("end enumerate");

    (displays, infos)
}

async fn serve(
    displays: &mut Displays,
    rx: &mut tokio::sync::watch::Receiver<EventToSub>,
    output: &mut Sender<AppMsg>,
    retry: &mut RetrySchedule,
) -> RescanReason {
    loop {
        let some_missing = displays.len() < connected_external_outputs();
        let some_unresponsive = displays.values().any(|d| !d.responding);
        let should_retry = (some_missing || some_unresponsive) && !retry.exhausted();

        tokio::select! {
            changed = rx.changed() => {
                changed.unwrap();
                let event = rx.borrow_and_update().clone();
                match event {
                    EventToSub::RefreshBrightness => {
                        refresh_brightness(displays, output, false).await;
                    }
                    EventToSub::RescanDisplays => return RescanReason::Requested,
                    EventToSub::Set(id, value) => set_brightness(displays, id, value).await,
                }
            }
            _ = tokio::time::sleep(retry.delay), if should_retry => {
                retry.advance();
                if some_missing {
                    info!("fewer displays found than connected outputs, rescanning (attempt {})", retry.attempts);
                    return RescanReason::DisplaysMissing;
                }
                info!("retrying unresponsive displays (attempt {})", retry.attempts);
                refresh_brightness(displays, output, true).await;
            }
        }
    }
}

async fn refresh_brightness(
    displays: &mut Displays,
    output: &mut Sender<AppMsg>,
    only_unresponsive: bool,
) {
    for (id, cached) in displays.iter_mut() {
        if only_unresponsive && cached.responding {
            continue;
        }

        let display = Arc::clone(&cached.display);
        let brightness =
            tokio::task::spawn_blocking(move || read_brightness(&mut display.lock().unwrap()))
                .await
                .unwrap();

        if let Some(value) = brightness {
            cached.responding = true;
            output
                .send(AppMsg::BrightnessWasUpdated(id.clone(), value))
                .await
                .unwrap();
        }
    }
}

async fn set_brightness(displays: &Displays, id: DisplayId, value: ScreenBrightness) {
    debug_assert!(value <= 100);
    let Some(cached) = displays.get(&id) else {
        warn!("can't set brightness of unknown display {id}");
        return;
    };
    let display = Arc::clone(&cached.display);

    tokio::task::spawn_blocking(move || {
        if let Err(err) = display
            .lock()
            .unwrap()
            .handle
            .set_vcp_feature(BRIGHTNESS_CODE, value)
        {
            error!("{:?}", err);
        }
    })
    .await
    .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
}

fn read_brightness(display: &mut Display) -> Option<u16> {
    let name = display
        .info
        .model_name
        .clone()
        .unwrap_or_else(|| display.info.id.clone());

    match display.handle.get_vcp_feature(BRIGHTNESS_CODE) {
        Ok(v) if v.value() <= v.maximum() => Some(v.value()),
        Ok(v) => {
            warn!(
                "ignoring invalid brightness of {name}: {} (max {})",
                v.value(),
                v.maximum()
            );
            None
        }
        Err(e) => {
            warn!("can't get brightness of {name}: {e}");
            None
        }
    }
}

fn connected_external_outputs() -> usize {
    const INTERNAL_CONNECTORS: [&str; 4] = ["eDP", "LVDS", "DSI", "Writeback"];

    let Ok(entries) = std::fs::read_dir("/sys/class/drm") else {
        return 0;
    };

    entries
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let Some((_, connector)) = name.split_once('-') else {
                return false;
            };
            !INTERNAL_CONNECTORS.iter().any(|c| connector.starts_with(c))
                && std::fs::read_to_string(entry.path().join("status"))
                    .is_ok_and(|s| s.trim() == "connected")
        })
        .count()
}
