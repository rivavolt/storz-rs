use std::io::{self, IsTerminal, Write};
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail};
use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use clap_complete::engine::{ArgValueCandidates, CompletionCandidate};
use futures::StreamExt;
use serde_json::json;
#[cfg(unix)]
use storz_rs::UnixDevice;
use storz_rs::{
    DeviceModel, DeviceState, HttpDevice, VaporizerControl, Workflow, WorkflowRunner, WorkflowStep,
    connect, discover_first, get_adapter, utils,
};

macro_rules! outln {
    ($($arg:tt)*) => {{
        let mut stdout = io::stdout().lock();
        if let Err(e) = writeln!(stdout, $($arg)*) {
            if e.kind() == io::ErrorKind::BrokenPipe {
                std::process::exit(0);
            }
            return Err(e.into());
        }
        if let Err(e) = stdout.flush() {
            if e.kind() == io::ErrorKind::BrokenPipe {
                std::process::exit(0);
            }
            return Err(e.into());
        }
    }};
}

fn switch_candidates() -> Vec<CompletionCandidate> {
    vec![
        CompletionCandidate::new("on").help(Some("Turn on".into())),
        CompletionCandidate::new("off").help(Some("Turn off".into())),
        CompletionCandidate::new("toggle").help(Some("Flip current state".into())),
    ]
}

fn unit_candidates() -> Vec<CompletionCandidate> {
    vec![
        CompletionCandidate::new("celsius").help(Some("Degrees Celsius (°C)".into())),
        CompletionCandidate::new("fahrenheit").help(Some("Degrees Fahrenheit (°F)".into())),
        CompletionCandidate::new("c").help(Some("Degrees Celsius (°C)".into())),
        CompletionCandidate::new("f").help(Some("Degrees Fahrenheit (°F)".into())),
        CompletionCandidate::new("toggle").help(Some("Flip between °C and °F".into())),
    ]
}

fn config_key_candidates() -> Vec<CompletionCandidate> {
    vec![
        CompletionCandidate::new("brightness")
            .help(Some("Display brightness (0-100, +N/-N)".into())),
        CompletionCandidate::new("setpoint-alert")
            .help(Some("Setpoint-reached alert (on|off|toggle)".into())),
        CompletionCandidate::new("vibration")
            .help(Some("Alias for setpoint-alert (on|off|toggle)".into())),
        CompletionCandidate::new("display-on-cooling").help(Some(
            "Keep display lit while cooling (on|off|toggle)".into(),
        )),
        CompletionCandidate::new("shutoff")
            .help(Some("Auto-shutoff duration (e.g. 30m, 1800, +5m)".into())),
        CompletionCandidate::new("unit")
            .help(Some("Displayed temperature unit (c|f|toggle)".into())),
    ]
}

#[derive(Parser)]
#[command(
    name = "volcano",
    version,
    about = "Control a Storz & Bickel vaporizer over BLE or volcano-daemon",
    infer_subcommands = true,
    infer_long_args = true
)]
struct Cli {
    /// Route through a volcano-daemon (http://..., https://..., unix:///..., or socket path)
    #[arg(long, global = true, env = "VOLCANO_DAEMON")]
    daemon: Option<String>,

    /// Local volcano-daemon Unix socket path (overrides VOLCANO_DAEMON)
    #[arg(long, global = true, env = "VOLCANO_SOCKET")]
    socket: Option<PathBuf>,

    /// Use the local volcano-daemon socket (or http://127.0.0.1:8814), whatever VOLCANO_DAEMON is set to
    #[arg(short = 'L', long, global = true)]
    local: bool,

    /// Connect directly over local BLE instead of using a daemon
    #[arg(long, global = true, conflicts_with_all = ["local", "socket"])]
    ble: bool,

    /// Device name substring or BLE address for direct BLE mode (default: first S&B device found)
    #[arg(short, long, global = true)]
    device: Option<String>,

    /// BLE scan timeout in seconds (direct BLE mode)
    #[arg(short, long, global = true, default_value_t = 15)]
    timeout: u64,

    /// Structured JSON output on every command
    #[arg(long, global = true)]
    json: bool,

    /// Print bare values only on reads (for scripts), stay silent on mutations
    #[arg(short, long, global = true)]
    quiet: bool,

    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Show a state snapshot: temperatures, heater, pump (default with no arguments)
    #[command(alias = "st")]
    Status,
    /// Get or set target temperature: absolute (185, 185c, 365f) or relative (+5, -10); bare prints current and target
    #[command(visible_alias = "t", alias = "temperature")]
    Temp {
        #[arg(allow_hyphen_values = true)]
        value: Option<String>,
    },
    /// Get or set heater state: on, off, or toggle; bare prints current
    #[command(visible_alias = "heater")]
    Heat {
        #[arg(add = ArgValueCandidates::new(switch_candidates))]
        state: Option<String>,
    },
    /// Get or set air pump state (Volcano only): on, off, or toggle; bare prints current
    #[command(alias = "air")]
    Pump {
        #[arg(add = ArgValueCandidates::new(switch_candidates))]
        state: Option<String>,
    },
    /// Run the pump for a fixed duration (e.g. 30, 30s, 1m) to fill a bag; Ctrl-C stops the pump cleanly
    Fill {
        /// Total pump duration (seconds or human duration like 30s, 1m)
        duration: String,
        /// Pulse mode: pump in bursts of this duration, pausing between them so the chamber reheats
        #[arg(long, value_name = "DUR")]
        pulse: Option<String>,
        /// Pause between pulses (default 10s, only with --pulse)
        #[arg(long, value_name = "DUR", default_value = "10s", requires = "pulse")]
        rest: String,
    },
    /// Stream live state updates until interrupted (NDJSON when piped or with --json)
    Watch,
    /// Show device info (serial, firmware, heating hours)
    Info,
    /// Get or set display brightness: absolute (0-100, off, max) or relative (+10, -15); bare prints current
    #[command(alias = "led")]
    Brightness {
        #[arg(allow_hyphen_values = true)]
        value: Option<String>,
    },
    /// Get or set setpoint-reached alert (Volcano: pump pulse; Venty/Veazy: vibration): on, off, or toggle; bare prints current
    #[command(visible_alias = "setpoint-alert", alias = "alert")]
    Vibration {
        #[arg(add = ArgValueCandidates::new(switch_candidates))]
        state: Option<String>,
    },
    /// Get or set whether the display stays lit while cooling (Volcano): on, off, or toggle; bare prints current
    #[command(alias = "cooling-display")]
    DisplayOnCooling {
        #[arg(add = ArgValueCandidates::new(switch_candidates))]
        state: Option<String>,
    },
    /// Get or set auto-shutoff time: absolute (1800, 30m, 1h) or relative (+5m, -300); bare prints current
    #[command(alias = "auto-off")]
    Shutoff {
        #[arg(allow_hyphen_values = true)]
        duration: Option<String>,
    },
    /// Get or set displayed temperature unit: c, f, celsius, fahrenheit, or toggle; bare prints current
    Unit {
        #[arg(add = ArgValueCandidates::new(unit_candidates))]
        unit: Option<String>,
    },
    /// Show all settings, get one (`config brightness`), or set one (`config brightness +10`)
    #[command(alias = "settings")]
    Config {
        /// brightness | setpoint-alert | vibration | display-on-cooling | shutoff | unit
        #[arg(add = ArgValueCandidates::new(config_key_candidates))]
        key: Option<String>,
        /// New value (supports relative +N/-N, toggle, human durations)
        #[arg(allow_hyphen_values = true)]
        value: Option<String>,
    },
    /// Run a workflow: comma-separated steps of TEMP:HOLD_SECS:PUMP_SECS, e.g. "185:60:8,195:45:8"
    Workflow { steps: String },
    /// Wait until the current temperature reaches the target (or a given temperature)
    WaitTemp {
        /// Temperature to wait for (e.g. 185, 185c, 365f); defaults to the device's target
        #[arg(allow_hyphen_values = true)]
        temp: Option<String>,
        /// Give up after this duration (e.g. 5m, 300s)
        #[arg(long, value_name = "DUR")]
        wait_timeout: Option<String>,
    },
    /// Emit shell completions on stdout
    #[command(hide = true)]
    Completions { shell: clap_complete::Shell },
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum SwitchAction {
    On,
    Off,
    Toggle,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum UnitAction {
    Celsius,
    Fahrenheit,
    Toggle,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum TempChange {
    Absolute(f32),
    Delta(f32),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum BrightnessChange {
    Absolute(u16),
    Delta(i32),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum DurationChange {
    Absolute(u16),
    Delta(i32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConfigKey {
    Brightness,
    SetpointAlert,
    DisplayOnCooling,
    Shutoff,
    Unit,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum BackendSpec {
    Ble,
    Http(String),
    #[cfg(unix)]
    Unix(PathBuf),
}

fn parse_switch(raw: &str) -> Result<SwitchAction> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "on" | "true" | "yes" | "1" => Ok(SwitchAction::On),
        "off" | "false" | "no" | "0" => Ok(SwitchAction::Off),
        "toggle" | "flip" => Ok(SwitchAction::Toggle),
        other => bail!("expected on, off, or toggle, got {other:?}"),
    }
}

fn parse_unit(raw: &str) -> Result<UnitAction> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "c" | "°c" | "celsius" => Ok(UnitAction::Celsius),
        "f" | "°f" | "fahrenheit" => Ok(UnitAction::Fahrenheit),
        "toggle" | "flip" => Ok(UnitAction::Toggle),
        other => bail!("expected c, f, celsius, fahrenheit, or toggle, got {other:?}"),
    }
}

fn parse_config_key(raw: &str) -> Result<ConfigKey> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "brightness" | "led" => Ok(ConfigKey::Brightness),
        "setpoint-alert" | "setpoint_alert" | "vibration" | "alert" => Ok(ConfigKey::SetpointAlert),
        "display-on-cooling" | "display_on_cooling" | "cooling-display" => {
            Ok(ConfigKey::DisplayOnCooling)
        }
        "shutoff" | "shutoff-time" | "shutoff_seconds" | "auto-off" => Ok(ConfigKey::Shutoff),
        "unit" | "temperature-unit" => Ok(ConfigKey::Unit),
        other => bail!(
            "unknown setting {other:?} (expected brightness, setpoint-alert, display-on-cooling, shutoff, or unit)"
        ),
    }
}

fn parse_temp_change(raw: &str) -> Result<TempChange> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("empty temperature");
    }
    let is_delta = s.starts_with('+') || s.starts_with('-');
    let lower = s.to_ascii_lowercase();
    let (num_str, is_fahrenheit) = if let Some(n) = lower.strip_suffix("°f") {
        (n, true)
    } else if let Some(n) = lower.strip_suffix('f') {
        (n, true)
    } else if let Some(n) = lower.strip_suffix("°c") {
        (n, false)
    } else if let Some(n) = lower.strip_suffix('c') {
        (n, false)
    } else {
        (lower.as_str(), false)
    };
    let val: f32 = num_str.trim().parse().with_context(|| {
        format!("invalid temperature {raw:?} (expected e.g. 185, 185c, 365f, +5, -10)")
    })?;
    if !val.is_finite() {
        bail!("temperature must be finite");
    }
    if is_delta {
        let delta_c = if is_fahrenheit { val / 1.8 } else { val };
        Ok(TempChange::Delta(delta_c))
    } else {
        let c = if is_fahrenheit {
            utils::fahrenheit_to_celsius(val)
        } else {
            val
        };
        if !(utils::TEMP_MIN..=utils::TEMP_MAX).contains(&c) {
            bail!(
                "temperature {c:.1}°C out of range ({:.0}–{:.0}°C)",
                utils::TEMP_MIN,
                utils::TEMP_MAX
            );
        }
        Ok(TempChange::Absolute(c))
    }
}

fn parse_brightness_change(raw: &str) -> Result<BrightnessChange> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("empty brightness");
    }
    match s.to_ascii_lowercase().as_str() {
        "off" => return Ok(BrightnessChange::Absolute(0)),
        "max" | "full" => return Ok(BrightnessChange::Absolute(100)),
        _ => {}
    }
    let stripped = s.strip_suffix('%').unwrap_or(s).trim();
    if stripped.starts_with('+') || stripped.starts_with('-') {
        let delta: i32 = stripped.parse().with_context(|| {
            format!("invalid brightness delta {raw:?} (expected 0-100, +N, -N)")
        })?;
        return Ok(BrightnessChange::Delta(delta));
    }
    let val: u16 = stripped.parse().with_context(|| {
        format!("invalid brightness {raw:?} (expected 0-100, +N, -N, off, max)")
    })?;
    Ok(BrightnessChange::Absolute(val))
}

fn parse_duration_secs(raw: &str) -> Result<u64> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("empty duration");
    }
    if let Ok(secs) = s.parse::<u64>() {
        return Ok(secs);
    }
    let lower = s.to_ascii_lowercase();
    let mut total: f64 = 0.0;
    let mut rest = lower.as_str();
    let mut saw_any = false;
    while !rest.is_empty() {
        let num_end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        if num_end == 0 {
            bail!("invalid duration {raw:?} (expected seconds or e.g. 30s, 30m, 1h30m)");
        }
        let n: f64 = rest[..num_end]
            .parse()
            .with_context(|| format!("invalid duration {raw:?}"))?;
        rest = &rest[num_end..];
        let unit_end = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = &rest[..unit_end];
        rest = &rest[unit_end..];
        let mult = match unit {
            "" | "s" | "sec" | "secs" => 1.0,
            "m" | "min" | "mins" => 60.0,
            "h" | "hr" | "hrs" => 3600.0,
            other => bail!("unknown duration unit {other:?} in {raw:?} (use s, m, h)"),
        };
        total += n * mult;
        saw_any = true;
    }
    if !saw_any || !total.is_finite() || total < 0.0 {
        bail!("invalid duration {raw:?}");
    }
    Ok(total.round() as u64)
}

fn parse_shutoff_change(raw: &str) -> Result<DurationChange> {
    let s = raw.trim();
    if s.is_empty() {
        bail!("empty shutoff duration");
    }
    if let Some(rest) = s.strip_prefix('+') {
        let secs = parse_duration_secs(rest)?;
        let delta = i32::try_from(secs).context("shutoff delta too large")?;
        return Ok(DurationChange::Delta(delta));
    }
    if let Some(rest) = s.strip_prefix('-') {
        let secs = parse_duration_secs(rest)?;
        let delta = i32::try_from(secs).context("shutoff delta too large")?;
        return Ok(DurationChange::Delta(-delta));
    }
    let secs = parse_duration_secs(s)?;
    let val = u16::try_from(secs)
        .with_context(|| format!("shutoff duration {secs}s exceeds max {}s", u16::MAX))?;
    Ok(DurationChange::Absolute(val))
}

fn format_span(secs: u64) -> String {
    if secs >= 3600 {
        let h = secs / 3600;
        let m = (secs % 3600) / 60;
        let s = secs % 60;
        match (m, s) {
            (0, 0) => format!("{h}h"),
            (_, 0) => format!("{h}h{m:02}m"),
            _ => format!("{h}h{m:02}m{s:02}s"),
        }
    } else if secs >= 60 {
        let m = secs / 60;
        let s = secs % 60;
        if s == 0 {
            format!("{m}m")
        } else {
            format!("{m}m{s:02}s")
        }
    } else {
        format!("{secs}s")
    }
}

fn format_shutoff(secs: u16) -> String {
    if secs >= 60 {
        format!("{secs}s ({})", format_span(secs as u64))
    } else {
        format!("{secs}s")
    }
}

fn on_off(b: bool) -> &'static str {
    if b { "on" } else { "off" }
}

fn brightness_max(model: DeviceModel) -> u16 {
    match model {
        DeviceModel::VolcanoHybrid => 100,
        DeviceModel::Venty | DeviceModel::Veazy | DeviceModel::Crafty => 255,
    }
}

#[cfg(unix)]
fn default_socket_path() -> PathBuf {
    if let Ok(p) = std::env::var("VOLCANO_SOCKET") {
        if !p.trim().is_empty() {
            return PathBuf::from(p);
        }
    }
    let runtime = std::env::var("XDG_RUNTIME_DIR").unwrap_or_else(|_| "/tmp".into());
    PathBuf::from(runtime).join("volcano.sock")
}

fn parse_daemon_spec(raw: &str) -> Result<BackendSpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("empty daemon URL");
    }
    #[cfg(unix)]
    if let Some(path) = trimmed.strip_prefix("unix://") {
        if path.is_empty() {
            bail!("unix:// endpoint needs a socket path");
        }
        return Ok(BackendSpec::Unix(PathBuf::from(path)));
    }
    #[cfg(unix)]
    if trimmed.starts_with('/') || trimmed.starts_with("./") {
        return Ok(BackendSpec::Unix(PathBuf::from(trimmed)));
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return Ok(BackendSpec::Http(trimmed.to_string()));
    }
    bail!("unsupported daemon URL {trimmed:?} (expected http://, https://, or unix://)")
}

fn resolve_backend(
    cli: &Cli,
    daemon_was_typed: bool,
    socket_was_typed: bool,
) -> Result<BackendSpec> {
    if cli.ble {
        if daemon_was_typed {
            bail!("--ble and --daemon cannot be used together");
        }
        return Ok(BackendSpec::Ble);
    }
    if socket_was_typed {
        if let Some(path) = &cli.socket {
            if !path.as_os_str().is_empty() {
                #[cfg(unix)]
                return Ok(BackendSpec::Unix(path.clone()));
                #[cfg(not(unix))]
                bail!("--socket is only supported on Unix platforms");
            }
        }
    }
    if cli.local {
        if daemon_was_typed {
            bail!("--local and --daemon name two different daemons; use one or the other");
        }
        #[cfg(unix)]
        {
            let sock = default_socket_path();
            if sock.exists() {
                return Ok(BackendSpec::Unix(sock));
            }
        }
        return Ok(BackendSpec::Http("http://127.0.0.1:8814".into()));
    }
    let daemon_url = cli
        .daemon
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| {
            std::env::var("VOLCANO_URL")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });
    if daemon_was_typed {
        if let Some(url) = daemon_url {
            return parse_daemon_spec(&url);
        }
    }
    if let Some(path) = &cli.socket {
        if !path.as_os_str().is_empty() {
            #[cfg(unix)]
            return Ok(BackendSpec::Unix(path.clone()));
            #[cfg(not(unix))]
            bail!("--socket is only supported on Unix platforms");
        }
    }
    if let Some(url) = daemon_url {
        return parse_daemon_spec(&url);
    }
    #[cfg(unix)]
    {
        let sock = default_socket_path();
        if sock.exists() {
            return Ok(BackendSpec::Unix(sock));
        }
    }
    Ok(BackendSpec::Ble)
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    clap_complete::CompleteEnv::with_factory(Cli::command).complete();

    if let Err(e) = real_main().await {
        eprintln!("volcano: {e:#}");
        std::process::exit(1);
    }
}

async fn real_main() -> Result<()> {
    let matches = Cli::command().get_matches();
    let daemon_was_typed =
        matches.value_source("daemon") == Some(clap::parser::ValueSource::CommandLine);
    let socket_was_typed =
        matches.value_source("socket") == Some(clap::parser::ValueSource::CommandLine);
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());

    let cmd = cli.command.as_ref().unwrap_or(&Command::Status);

    // Completions run before any device connect, so a powered-off vaporizer never breaks shell startup.
    if let Command::Completions { shell } = cmd {
        clap_complete::generate(
            *shell,
            &mut Cli::command(),
            "volcano",
            &mut std::io::stdout(),
        );
        return Ok(());
    }

    // Validate command arguments before contacting the daemon or scanning BLE.
    validate_command(cmd)?;

    let spec = resolve_backend(&cli, daemon_was_typed, socket_was_typed)?;
    let is_direct_ble = matches!(spec, BackendSpec::Ble);
    let device: Box<dyn VaporizerControl> = match spec {
        BackendSpec::Http(url) => Box::new(HttpDevice::new(&url).context("invalid daemon URL")?),
        #[cfg(unix)]
        BackendSpec::Unix(path) => Box::new(UnixDevice::new(path)),
        BackendSpec::Ble => {
            let adapter = get_adapter().await.context("no BLE adapter")?;
            let peripheral = discover_first(
                &adapter,
                Duration::from_secs(cli.timeout),
                cli.device.as_deref(),
            )
            .await
            .context("no Storz & Bickel device found (is it powered on?)")?;
            connect(peripheral).await.context("connect failed")?
        }
    };

    run(&cli, cmd, device.as_ref(), is_direct_ble).await
}

fn validate_command(cmd: &Command) -> Result<()> {
    match cmd {
        Command::Temp { value: Some(v) } => {
            parse_temp_change(v)?;
        }
        Command::Heat { state: Some(s) }
        | Command::Pump { state: Some(s) }
        | Command::Vibration { state: Some(s) }
        | Command::DisplayOnCooling { state: Some(s) } => {
            parse_switch(s)?;
        }
        Command::Brightness { value: Some(v) } => {
            parse_brightness_change(v)?;
        }
        Command::Shutoff { duration: Some(d) } => {
            parse_shutoff_change(d)?;
        }
        Command::Unit { unit: Some(u) } => {
            parse_unit(u)?;
        }
        Command::Config {
            key: Some(k),
            value,
        } => {
            let key = parse_config_key(k)?;
            if let Some(v) = value {
                match key {
                    ConfigKey::Brightness => {
                        parse_brightness_change(v)?;
                    }
                    ConfigKey::SetpointAlert | ConfigKey::DisplayOnCooling => {
                        parse_switch(v)?;
                    }
                    ConfigKey::Shutoff => {
                        parse_shutoff_change(v)?;
                    }
                    ConfigKey::Unit => {
                        parse_unit(v)?;
                    }
                }
            }
        }
        Command::Fill {
            duration,
            pulse,
            rest,
        } => {
            if parse_duration_secs(duration)? == 0 {
                bail!("fill duration must be at least 1s");
            }
            if let Some(p) = pulse {
                if parse_duration_secs(p)? == 0 {
                    bail!("--pulse duration must be at least 1s");
                }
                parse_duration_secs(rest)?;
            }
        }
        Command::Workflow { steps } => {
            parse_workflow(steps)?;
        }
        Command::WaitTemp { temp, wait_timeout } => {
            if let Some(t) = temp {
                if matches!(parse_temp_change(t)?, TempChange::Delta(_)) {
                    bail!("wait-temp takes an absolute temperature, not a delta");
                }
            }
            if let Some(to) = wait_timeout {
                if parse_duration_secs(to)? == 0 {
                    bail!("--wait-timeout must be at least 1s");
                }
            }
        }
        _ => {}
    }
    Ok(())
}

async fn read_state(device: &dyn VaporizerControl, is_direct_ble: bool) -> Result<DeviceState> {
    if !is_direct_ble {
        // The daemon already maintains live notification state and seeds temperatures on connect.
        return Ok(device.get_state().await?);
    }
    let current = device.get_current_temperature().await.ok();
    let target = device.get_target_temperature().await.ok();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut state = device.get_state().await?;
    state.current_temp = current.or(state.current_temp);
    state.target_temp = target.or(state.target_temp);
    Ok(state)
}

async fn run(
    cli: &Cli,
    cmd: &Command,
    device: &dyn VaporizerControl,
    is_direct_ble: bool,
) -> Result<()> {
    match cmd {
        Command::Status => {
            let state = read_state(device, is_direct_ble).await?;
            if cli.json {
                let mut val = serde_json::to_value(&state)?;
                val["model"] = serde_json::to_value(device.device_model())?;
                outln!("{}", serde_json::to_string_pretty(&val)?);
            } else if cli.quiet {
                let cur = state.current_temp.map_or("-".into(), |t| format!("{t:.1}"));
                let tgt = state.target_temp.map_or("-".into(), |t| format!("{t:.1}"));
                outln!(
                    "{cur}\t{tgt}\t{}\t{}",
                    on_off(state.heater_on),
                    on_off(state.pump_on)
                );
            } else {
                let fmt = |t: Option<f32>| t.map_or("?".into(), |t| format!("{t:.1}°C"));
                outln!("model:   {}", device.device_model());
                outln!("current: {}", fmt(state.current_temp));
                outln!("target:  {}", fmt(state.target_temp));
                outln!("heater:  {}", on_off(state.heater_on));
                outln!("pump:    {}", on_off(state.pump_on));
                if state.fan_on {
                    outln!("fan:     on");
                }
                if state.setpoint_reached {
                    outln!("ready:   yes");
                }
                if let Some(secs) = state
                    .settings
                    .as_ref()
                    .and_then(|s| s.auto_shutdown_seconds)
                {
                    if secs > 0 {
                        outln!("shutoff: {} remaining", format_span(secs as u64));
                    }
                }
            }
        }
        Command::Temp { value: None } => {
            let state = read_state(device, is_direct_ble).await?;
            let current = match state.current_temp {
                Some(t) => t,
                None => device.get_current_temperature().await?,
            };
            let target = match state.target_temp {
                Some(t) => t,
                None => device.get_target_temperature().await?,
            };
            if cli.json {
                outln!("{}", json!({"current": current, "target": target}));
            } else if cli.quiet {
                outln!("{current:.1}\t{target:.1}");
            } else {
                outln!("current {current:.1}°C → target {target:.1}°C");
            }
        }
        Command::Temp { value: Some(raw) } => {
            let target = match parse_temp_change(raw)? {
                TempChange::Absolute(c) => c,
                TempChange::Delta(delta) => {
                    let current_target = device.get_target_temperature().await?;
                    let next = ((current_target + delta) * 10.0).round() / 10.0;
                    if !(utils::TEMP_MIN..=utils::TEMP_MAX).contains(&next) {
                        bail!(
                            "target {next:.1}°C (from {current_target:.1}°C {delta:+.1}°C) out of range ({:.0}–{:.0}°C)",
                            utils::TEMP_MIN,
                            utils::TEMP_MAX
                        );
                    }
                    next
                }
            };
            device.set_target_temperature(target).await?;
            if cli.json {
                outln!("{}", json!({"target": target}));
            } else if !cli.quiet {
                outln!("target {target:.1}°C");
            }
        }
        Command::Heat { state: None } => {
            let state = read_state(device, is_direct_ble).await?;
            if cli.json {
                outln!("{}", json!({"heater": state.heater_on}));
            } else {
                outln!("{}", on_off(state.heater_on));
            }
        }
        Command::Heat { state: Some(raw) } => {
            let next = match parse_switch(raw)? {
                SwitchAction::On => true,
                SwitchAction::Off => false,
                SwitchAction::Toggle => !read_state(device, is_direct_ble).await?.heater_on,
            };
            if next {
                device.heater_on().await?;
            } else {
                device.heater_off().await?;
            }
            if cli.json {
                outln!("{}", json!({"heater": next}));
            } else if !cli.quiet {
                outln!("heater {}", on_off(next));
            }
        }
        Command::Pump { state: None } => {
            let state = read_state(device, is_direct_ble).await?;
            if cli.json {
                outln!("{}", json!({"pump": state.pump_on}));
            } else {
                outln!("{}", on_off(state.pump_on));
            }
        }
        Command::Pump { state: Some(raw) } => {
            let next = match parse_switch(raw)? {
                SwitchAction::On => true,
                SwitchAction::Off => false,
                SwitchAction::Toggle => !read_state(device, is_direct_ble).await?.pump_on,
            };
            if next {
                device.pump_on().await?;
            } else {
                device.pump_off().await?;
            }
            if cli.json {
                outln!("{}", json!({"pump": next}));
            } else if !cli.quiet {
                outln!("pump {}", on_off(next));
            }
        }
        Command::Brightness { value } => {
            handle_brightness(cli, device, value.as_deref()).await?;
        }
        Command::Vibration { state } => {
            handle_setpoint_alert(cli, device, state.as_deref()).await?;
        }
        Command::DisplayOnCooling { state } => {
            handle_display_on_cooling(cli, device, state.as_deref()).await?;
        }
        Command::Shutoff { duration } => {
            handle_shutoff(cli, device, duration.as_deref()).await?;
        }
        Command::Unit { unit } => {
            handle_unit(cli, device, unit.as_deref()).await?;
        }
        Command::Config { key, value } => match key.as_deref() {
            None => {
                let s = device.get_settings().await?;
                if cli.json {
                    outln!("{}", serde_json::to_string_pretty(&s)?);
                } else {
                    outln!(
                        "brightness:         {}",
                        s.brightness.map_or("?".into(), |v| format!("{v}%"))
                    );
                    outln!("setpoint-alert:     {}", on_off(s.vibration));
                    outln!("display-on-cooling: {}", on_off(s.display_on_cooling));
                    outln!(
                        "shutoff:            {}",
                        s.shutoff_seconds.map_or("?".into(), format_shutoff)
                    );
                    outln!(
                        "unit:               {}",
                        if s.is_celsius {
                            "celsius"
                        } else {
                            "fahrenheit"
                        }
                    );
                }
            }
            Some(k) => match parse_config_key(k)? {
                ConfigKey::Brightness => handle_brightness(cli, device, value.as_deref()).await?,
                ConfigKey::SetpointAlert => {
                    handle_setpoint_alert(cli, device, value.as_deref()).await?
                }
                ConfigKey::DisplayOnCooling => {
                    handle_display_on_cooling(cli, device, value.as_deref()).await?
                }
                ConfigKey::Shutoff => handle_shutoff(cli, device, value.as_deref()).await?,
                ConfigKey::Unit => handle_unit(cli, device, value.as_deref()).await?,
            },
        },
        Command::Fill {
            duration,
            pulse,
            rest,
        } => {
            let seconds = parse_duration_secs(duration)?;
            let pulse_secs = pulse.as_deref().map(parse_duration_secs).transpose()?;
            let rest_secs = parse_duration_secs(rest)?;
            run_fill(cli, device, seconds, pulse_secs, rest_secs).await?;
        }
        Command::Watch => {
            let as_json = cli.json || !io::stdout().is_terminal();
            let mut stream = device.subscribe_state().await?;
            while let Some(state) = stream.next().await {
                if as_json {
                    outln!("{}", serde_json::to_string(&state)?);
                } else {
                    let cur = state
                        .current_temp
                        .map_or("?".into(), |t| format!("{t:.1}°C"));
                    let tgt = state
                        .target_temp
                        .map_or("?".into(), |t| format!("{t:.1}°C"));
                    outln!(
                        "{cur} → {tgt}  heater={}  pump={}",
                        on_off(state.heater_on),
                        on_off(state.pump_on)
                    );
                }
            }
        }
        Command::Info => {
            let info = device.get_device_info().await?;
            if cli.json {
                let mut val = serde_json::to_value(&info)?;
                val["model"] = serde_json::to_value(device.device_model())?;
                outln!("{}", serde_json::to_string_pretty(&val)?);
            } else if cli.quiet {
                outln!("{}", info.serial_number.as_deref().unwrap_or("-"));
            } else {
                outln!("model:    {}", device.device_model());
                if let Some(v) = &info.serial_number {
                    outln!("serial:   {v}");
                }
                if let Some(v) = &info.firmware_version {
                    outln!("firmware: {v}");
                }
                if let Some(v) = &info.firmware_ble_version {
                    outln!("ble fw:   {v}");
                }
                if let (Some(h), Some(m)) = (info.hours_of_heating, info.minutes_of_heating) {
                    outln!("heating:  {h}h {m}m");
                }
            }
        }
        Command::Workflow { steps } => {
            let workflow = parse_workflow(steps)?;
            let count = workflow.steps.len();
            if !cli.json && !cli.quiet {
                eprintln!("running workflow: {count} step(s)");
            }
            let runner = WorkflowRunner::new();
            let interrupted = tokio::select! {
                res = runner.run(device, &workflow) => {
                    res?;
                    false
                }
                _ = tokio::signal::ctrl_c() => {
                    runner.stop(device).await;
                    true
                }
            };
            if interrupted {
                bail!("workflow interrupted (pump and heater turned off)");
            }
            if cli.json {
                outln!("{}", json!({"ok": true, "steps": count}));
            } else if !cli.quiet {
                outln!("workflow complete ({count} steps)");
            }
        }
        Command::WaitTemp { temp, wait_timeout } => {
            let target = match temp.as_deref() {
                Some(raw) => match parse_temp_change(raw)? {
                    TempChange::Absolute(c) => c,
                    TempChange::Delta(_) => unreachable!("validated before connect"),
                },
                None => device.get_target_temperature().await?,
            };
            let timeout = wait_timeout
                .as_deref()
                .map(parse_duration_secs)
                .transpose()?
                .map(Duration::from_secs);
            let reached = match timeout {
                Some(dur) => tokio::time::timeout(dur, wait_for_temp(device, target, cli.quiet))
                    .await
                    .map_err(|_| anyhow!("timed out waiting for {target:.1}°C"))??,
                None => wait_for_temp(device, target, cli.quiet).await?,
            };
            if cli.json {
                outln!("{}", json!({"reached": reached, "target": target}));
            } else if cli.quiet {
                outln!("{reached:.1}");
            } else {
                outln!("reached {reached:.1}°C");
            }
        }
        Command::Completions { .. } => unreachable!("handled before device connect"),
    }
    Ok(())
}

async fn handle_brightness(
    cli: &Cli,
    device: &dyn VaporizerControl,
    raw: Option<&str>,
) -> Result<()> {
    let Some(raw) = raw else {
        let settings = device.get_settings().await?;
        let val = settings
            .brightness
            .context("device did not report brightness")?;
        if cli.json {
            outln!("{}", json!({"brightness": val}));
        } else if cli.quiet {
            outln!("{val}");
        } else {
            outln!("{val}%");
        }
        return Ok(());
    };

    let max = brightness_max(device.device_model());
    let next = match parse_brightness_change(raw)? {
        BrightnessChange::Absolute(v) => {
            if v > max {
                bail!("brightness {v} out of range (0–{max})");
            }
            v
        }
        BrightnessChange::Delta(delta) => {
            let current = device
                .get_settings()
                .await?
                .brightness
                .context("device did not report current brightness")?;
            (i32::from(current) + delta).clamp(0, i32::from(max)) as u16
        }
    };
    device.set_brightness(next).await?;
    if cli.json {
        outln!("{}", json!({"brightness": next}));
    } else if !cli.quiet {
        outln!("brightness {next}%");
    }
    Ok(())
}

async fn handle_setpoint_alert(
    cli: &Cli,
    device: &dyn VaporizerControl,
    raw: Option<&str>,
) -> Result<()> {
    let Some(raw) = raw else {
        let on = device.get_settings().await?.vibration;
        if cli.json {
            outln!("{}", json!({"setpoint_alert": on, "vibration": on}));
        } else {
            outln!("{}", on_off(on));
        }
        return Ok(());
    };

    let next = match parse_switch(raw)? {
        SwitchAction::On => true,
        SwitchAction::Off => false,
        SwitchAction::Toggle => !device.get_settings().await?.vibration,
    };
    device.set_vibration(next).await?;
    if cli.json {
        outln!("{}", json!({"setpoint_alert": next, "vibration": next}));
    } else if !cli.quiet {
        outln!("setpoint-alert {}", on_off(next));
    }
    Ok(())
}

async fn handle_display_on_cooling(
    cli: &Cli,
    device: &dyn VaporizerControl,
    raw: Option<&str>,
) -> Result<()> {
    let Some(raw) = raw else {
        let on = device.get_settings().await?.display_on_cooling;
        if cli.json {
            outln!("{}", json!({"display_on_cooling": on}));
        } else {
            outln!("{}", on_off(on));
        }
        return Ok(());
    };

    let next = match parse_switch(raw)? {
        SwitchAction::On => true,
        SwitchAction::Off => false,
        SwitchAction::Toggle => !device.get_settings().await?.display_on_cooling,
    };
    device.set_display_on_cooling(next).await?;
    if cli.json {
        outln!("{}", json!({"display_on_cooling": next}));
    } else if !cli.quiet {
        outln!("display-on-cooling {}", on_off(next));
    }
    Ok(())
}

async fn handle_shutoff(cli: &Cli, device: &dyn VaporizerControl, raw: Option<&str>) -> Result<()> {
    let Some(raw) = raw else {
        let secs = device
            .get_settings()
            .await?
            .shutoff_seconds
            .context("device did not report shutoff time")?;
        if cli.json {
            outln!("{}", json!({"shutoff_seconds": secs}));
        } else if cli.quiet {
            outln!("{secs}");
        } else {
            outln!("{}", format_shutoff(secs));
        }
        return Ok(());
    };

    let next = match parse_shutoff_change(raw)? {
        DurationChange::Absolute(secs) => secs,
        DurationChange::Delta(delta) => {
            let current = device
                .get_settings()
                .await?
                .shutoff_seconds
                .context("device did not report current shutoff time")?;
            (i32::from(current) + delta).clamp(0, i32::from(u16::MAX)) as u16
        }
    };
    device.set_shutoff_time(next).await?;
    if cli.json {
        outln!("{}", json!({"shutoff_seconds": next}));
    } else if !cli.quiet {
        outln!("shutoff {}", format_shutoff(next));
    }
    Ok(())
}

async fn handle_unit(cli: &Cli, device: &dyn VaporizerControl, raw: Option<&str>) -> Result<()> {
    let Some(raw) = raw else {
        let is_celsius = device.get_settings().await?.is_celsius;
        let label = if is_celsius { "celsius" } else { "fahrenheit" };
        if cli.json {
            outln!("{}", json!({"unit": label, "is_celsius": is_celsius}));
        } else {
            outln!("{label}");
        }
        return Ok(());
    };

    let is_celsius = match parse_unit(raw)? {
        UnitAction::Celsius => true,
        UnitAction::Fahrenheit => false,
        UnitAction::Toggle => !device.get_settings().await?.is_celsius,
    };
    device.set_temperature_unit(is_celsius).await?;
    let label = if is_celsius { "celsius" } else { "fahrenheit" };
    if cli.json {
        outln!("{}", json!({"unit": label, "is_celsius": is_celsius}));
    } else if !cli.quiet {
        outln!("unit {label}");
    }
    Ok(())
}

async fn run_fill(
    cli: &Cli,
    device: &dyn VaporizerControl,
    seconds: u64,
    pulse: Option<u64>,
    rest: u64,
) -> Result<()> {
    let mut pumped = 0u64;
    let burst_len = pulse.unwrap_or(seconds).max(1);

    while pumped < seconds {
        if pumped > 0 && rest > 0 {
            let interrupted = tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(rest)) => false,
                _ = tokio::signal::ctrl_c() => true,
            };
            if interrupted {
                bail!("fill interrupted after {pumped}s");
            }
        }

        let burst = burst_len.min(seconds - pumped);
        device.pump_on().await?;
        let interrupted = tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(burst)) => false,
            _ = tokio::signal::ctrl_c() => true,
        };
        device.pump_off().await?;
        if interrupted {
            bail!("fill interrupted (pump turned off)");
        }
        pumped += burst;
        if pulse.is_some() && !cli.json && !cli.quiet {
            eprintln!("{pumped}/{seconds}s");
        }
    }

    if cli.json {
        outln!(
            "{}",
            json!({"pumped_seconds": seconds, "pulse_seconds": pulse, "rest_seconds": if pulse.is_some() { Some(rest) } else { None }})
        );
    } else if !cli.quiet {
        outln!("pumped for {}", format_span(seconds));
    }
    Ok(())
}

async fn wait_for_temp(device: &dyn VaporizerControl, target: f32, quiet: bool) -> Result<f32> {
    let mut stream = device.subscribe_state().await?;
    loop {
        let current = device.get_current_temperature().await?;
        if current >= target - 1.0 {
            return Ok(current);
        }
        if !quiet {
            eprintln!("{current:.1}°C / {target:.1}°C");
        }
        tokio::select! {
            _ = stream.next() => {}
            _ = tokio::time::sleep(Duration::from_secs(2)) => {}
        }
    }
}

fn parse_workflow(spec: &str) -> Result<Workflow> {
    let mut workflow = Workflow::new("cli");
    for part in spec.split(',') {
        let fields: Vec<&str> = part.trim().split(':').collect();
        if fields.len() != 3 {
            bail!("bad step {part:?}: expected TEMP:HOLD_SECS:PUMP_SECS");
        }
        workflow = workflow.add_step(WorkflowStep {
            temperature: fields[0].parse().context("bad temperature")?,
            hold_time_seconds: fields[1].parse().context("bad hold time")?,
            pump_time_seconds: fields[2].parse().context("bad pump time")?,
        });
    }
    if workflow.steps.is_empty() {
        bail!("empty workflow");
    }
    Ok(workflow)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn bare_commands_parse_as_getters() {
        for argv in [
            vec!["volcano"],
            vec!["volcano", "status"],
            vec!["volcano", "temp"],
            vec!["volcano", "heat"],
            vec!["volcano", "heater"],
            vec!["volcano", "pump"],
            vec!["volcano", "brightness"],
            vec!["volcano", "vibration"],
            vec!["volcano", "setpoint-alert"],
            vec!["volcano", "display-on-cooling"],
            vec!["volcano", "shutoff"],
            vec!["volcano", "unit"],
            vec!["volcano", "config"],
            vec!["volcano", "config", "brightness"],
            vec!["volcano", "config", "setpoint-alert"],
        ] {
            let cli = Cli::try_parse_from(&argv).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
            let cmd = cli.command.as_ref().unwrap_or(&Command::Status);
            validate_command(cmd).unwrap_or_else(|e| panic!("{argv:?}: {e}"));
        }
    }

    #[test]
    fn signed_deltas_and_human_durations_parse() {
        let cli = Cli::try_parse_from(["volcano", "brightness", "-15"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Brightness { value: Some(ref v) }) if v == "-15"
        ));
        assert_eq!(
            parse_brightness_change("-15").unwrap(),
            BrightnessChange::Delta(-15)
        );
        assert_eq!(
            parse_brightness_change("+20%").unwrap(),
            BrightnessChange::Delta(20)
        );
        assert_eq!(
            parse_brightness_change("off").unwrap(),
            BrightnessChange::Absolute(0)
        );
        assert_eq!(
            parse_brightness_change("max").unwrap(),
            BrightnessChange::Absolute(100)
        );

        let cli = Cli::try_parse_from(["volcano", "temp", "-5"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Temp { value: Some(ref v) }) if v == "-5"
        ));
        assert_eq!(parse_temp_change("-5").unwrap(), TempChange::Delta(-5.0));
        assert_eq!(
            parse_temp_change("185c").unwrap(),
            TempChange::Absolute(185.0)
        );
        let f_temp = parse_temp_change("365f").unwrap();
        match f_temp {
            TempChange::Absolute(c) => assert!((c - 185.0).abs() < 0.1),
            _ => panic!("expected absolute"),
        }

        let cli = Cli::try_parse_from(["volcano", "shutoff", "-5m"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Shutoff { duration: Some(ref d) }) if d == "-5m"
        ));
        assert_eq!(
            parse_shutoff_change("30m").unwrap(),
            DurationChange::Absolute(1800)
        );
        assert_eq!(
            parse_shutoff_change("+5m").unwrap(),
            DurationChange::Delta(300)
        );
        assert_eq!(
            parse_shutoff_change("-5m").unwrap(),
            DurationChange::Delta(-300)
        );
        assert_eq!(parse_duration_secs("1h30m").unwrap(), 5400);

        let cli = Cli::try_parse_from(["volcano", "config", "brightness", "-10"]).unwrap();
        assert!(matches!(
            cli.command,
            Some(Command::Config {
                key: Some(ref k),
                value: Some(ref v)
            }) if k == "brightness" && v == "-10"
        ));
    }

    #[test]
    fn toggle_and_unit_parsers() {
        assert_eq!(parse_switch("on").unwrap(), SwitchAction::On);
        assert_eq!(parse_switch("OFF").unwrap(), SwitchAction::Off);
        assert_eq!(parse_switch("toggle").unwrap(), SwitchAction::Toggle);
        assert!(parse_switch("maybe").is_err());

        assert_eq!(parse_unit("C").unwrap(), UnitAction::Celsius);
        assert_eq!(parse_unit("fahrenheit").unwrap(), UnitAction::Fahrenheit);
        assert_eq!(parse_unit("toggle").unwrap(), UnitAction::Toggle);
        assert!(parse_unit("kelvin").is_err());
    }

    #[test]
    fn daemon_endpoint_parsing() {
        assert_eq!(
            parse_daemon_spec("http://watts.tail.avolt.net:8814").unwrap(),
            BackendSpec::Http("http://watts.tail.avolt.net:8814".into())
        );
        #[cfg(unix)]
        {
            assert_eq!(
                parse_daemon_spec("unix:///run/user/1000/volcano.sock").unwrap(),
                BackendSpec::Unix(PathBuf::from("/run/user/1000/volcano.sock"))
            );
            assert_eq!(
                parse_daemon_spec("/tmp/volcano.sock").unwrap(),
                BackendSpec::Unix(PathBuf::from("/tmp/volcano.sock"))
            );
        }
        assert!(parse_daemon_spec("watts:8814").is_err());
    }
}
