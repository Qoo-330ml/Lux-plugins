/// Validate only the opaque target passed from a STRM file to ffprobe.
///
/// The legacy function name is kept for existing host/plugin call sites, but
/// the target is intentionally not parsed as a URL. STRM entries may contain
/// private or public addresses, hostnames, or paths. Reject empty strings,
/// control characters, oversized values, and leading `-` option-like values to
/// prevent CLI flag injection.
pub fn validate_remote_media_url(value: &str) -> bool {
    let trimmed = value.trim();
    !trimmed.is_empty()
        && !trimmed.starts_with('-')
        && trimmed.chars().count() <= 8 * 1024
        && !value.chars().any(char::is_control)
}
