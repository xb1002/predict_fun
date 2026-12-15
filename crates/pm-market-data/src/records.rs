use pm_contracts::{CanonicalEvent, EventEnvelope};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha1::{Digest, Sha1};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct NormalizedEvent {
    pub event: CanonicalEvent,
    pub raw_payload: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MetadataRecord {
    pub source: String,
    pub stream: String,
    pub key: String,
    pub event_id: String,
    pub ts_event_ns: i64,
    pub ts_init_ns: i64,
    pub server_time_source: String,
    pub ingest_track: Option<String>,
    pub payload: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum CaptureRecord {
    Event(NormalizedEvent),
    Metadata(MetadataRecord),
}

impl NormalizedEvent {
    pub fn envelope(&self) -> &EventEnvelope {
        self.event.envelope()
    }
}

impl CaptureRecord {
    pub fn fields(&self) -> (&str, &str, &str, &str, i64, i64) {
        match self {
            Self::Event(v) => {
                let e = v.envelope();
                (
                    &e.source,
                    &e.stream,
                    &e.key,
                    &e.event_id,
                    e.ts_event_ns,
                    e.ts_init_ns,
                )
            }
            Self::Metadata(e) => (
                &e.source,
                &e.stream,
                &e.key,
                &e.event_id,
                e.ts_event_ns,
                e.ts_init_ns,
            ),
        }
    }
    pub fn payload(&self) -> &Value {
        match self {
            Self::Event(v) => &v.raw_payload,
            Self::Metadata(v) => &v.payload,
        }
    }
}

/// 保留源 JSON 的键顺序，与 Python 的 payload 指纹一致。
pub fn fingerprint(value: &Value) -> String {
    let mut bytes = Vec::new();
    let payload = if let Some(text) = value.as_str() {
        text.as_bytes()
    } else {
        let mut serializer = serde_json::Serializer::with_formatter(&mut bytes, PythonJson);
        value.serialize(&mut serializer).unwrap();
        &bytes
    };
    format!("{:x}", Sha1::digest(payload))
}

struct PythonJson;

impl serde_json::ser::Formatter for PythonJson {
    fn write_f64<W: ?Sized + std::io::Write>(
        &mut self,
        writer: &mut W,
        value: f64,
    ) -> std::io::Result<()> {
        writer.write_all(python_float(&serde_json::to_string(&value)?).as_bytes())
    }
}

// Python repr 的科学计数法阈值、指数正号和两位指数会影响 payload SHA-1。
fn python_float(raw: &str) -> String {
    let (sign, raw) = raw.strip_prefix('-').map_or(("", raw), |r| ("-", r));
    let (mantissa, exponent) = raw
        .split_once('e')
        .map_or((raw, 0), |(m, e)| (m, e.parse::<i32>().unwrap()));
    let point = mantissa.find('.').unwrap_or(mantissa.len());
    let digits = mantissa.replace('.', "");
    let leading = digits.bytes().take_while(|b| *b == b'0').count();
    if leading == digits.len() {
        return format!("{sign}0.0");
    }
    let exponent = exponent + point as i32 - leading as i32 - 1;
    let digits = digits[leading..].trim_end_matches('0');
    if !(-4..16).contains(&exponent) {
        let fraction = if digits.len() > 1 {
            format!(".{}", &digits[1..])
        } else {
            String::new()
        };
        return format!(
            "{sign}{}{fraction}e{}{:02}",
            &digits[..1],
            if exponent >= 0 { '+' } else { '-' },
            exponent.abs()
        );
    }
    let point = exponent + 1;
    if point <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat((-point) as usize))
    } else if point as usize >= digits.len() {
        format!(
            "{sign}{digits}{}.0",
            "0".repeat(point as usize - digits.len())
        )
    } else {
        let point = point as usize;
        format!("{sign}{}.{}", &digits[..point], &digits[point..])
    }
}
