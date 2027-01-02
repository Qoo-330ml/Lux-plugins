//! Cloud FFprobe / MediaInfo cache client (`org.lux.ff-cache-probe`).

pub mod cbor;
pub mod client;
pub mod crypto_v2;
pub mod normalizer;

/// Structured error code returned when the cloud FF cache does not hold an entry for the target,
/// instructing Lux core to fall back automatically to its built-in container range probe.
pub const MEDIA_PROBE_CACHE_MISS_ERROR_CODE: &str = "MEDIA_PROBE_CACHE_MISS";
