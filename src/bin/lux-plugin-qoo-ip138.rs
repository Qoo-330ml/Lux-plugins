mod ip_location_plugin;

use ip_location_plugin::{
    IpLocationProviderIdentity, canonicalize_ip, invalid_response, read_limited_body,
    record_upstream_cooldown, shared_http_client, upstream_error,
};
use luxd::application::plugin_protocol::{IpLocationRpcResult, PluginRpcError};

const PLUGIN_ID: &str = "org.lux.qoo-ip138";
const PLUGIN_NAME: &str = "ip138 IP归属地查询";
const MAX_RESPONSE_BYTES: usize = 256 * 1024;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    ip_location_plugin::run_provider(
        IpLocationProviderIdentity {
            id: PLUGIN_ID,
            name: PLUGIN_NAME,
        },
        lookup_ipshudi,
    )
    .await
}

async fn lookup_ipshudi(ip: std::net::IpAddr) -> Result<IpLocationRpcResult, PluginRpcError> {
    let ip = canonicalize_ip(ip);
    let client = shared_http_client()?;
    let url = format!("https://www.ipshudi.com/{ip}.htm");
    let response = client
        .get(url)
        .header("dnt", "1")
        .send()
        .await
        .map_err(|_| upstream_error())?;
    let status = response.status();
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        record_upstream_cooldown(response.headers());
        return Err(upstream_error());
    }
    if !status.is_success() {
        return Err(upstream_error());
    }
    let body = read_limited_body(response, MAX_RESPONSE_BYTES).await?;
    parse_ipshudi_html(&body, ip)
}

fn parse_ipshudi_html(
    body: &[u8],
    query_ip: std::net::IpAddr,
) -> Result<IpLocationRpcResult, PluginRpcError> {
    let html = String::from_utf8_lossy(body);
    let mut location = None;
    let mut isp = None;
    for table in tag_contents(&html, "table") {
        for row in tag_contents(table, "tr") {
            let cells = row_cells(row);
            if cells.len() < 2 {
                continue;
            }
            let key = clean_html_text(cells[0]);
            let key = key.trim_end_matches([':', '：']).trim();
            let value = clean_html_text(cells[1]);
            if key == "归属地" && location.is_none() {
                location = (!value.is_empty()).then_some(value);
            } else if key == "运营商" && isp.is_none() {
                isp = (!value.is_empty()).then_some(value);
            }
        }
        if location.is_some() {
            break;
        }
    }
    let location = location.ok_or_else(invalid_response)?;
    Ok(IpLocationRpcResult {
        ip: canonicalize_ip(query_ip).to_string(),
        country: Some(location),
        province: None,
        city: None,
        district: None,
        street: None,
        isp,
        latitude: None,
        longitude: None,
    })
}

fn find_open_tag(lower: &str, start_cursor: usize, tag: &str) -> Option<usize> {
    let open_marker = format!("<{tag}");
    let mut cursor = start_cursor;
    while let Some(relative) = lower[cursor..].find(&open_marker) {
        let open = cursor + relative;
        let after = open + open_marker.len();
        let next = lower.as_bytes().get(after).copied();
        if matches!(next, Some(b'>' | b'/' | b' ' | b'\t' | b'\r' | b'\n')) {
            return Some(open);
        }
        cursor = after;
    }
    None
}

fn tag_contents<'a>(html: &'a str, tag: &str) -> Vec<&'a str> {
    let lower = html.to_ascii_lowercase();
    let close_marker = format!("</{tag}>");
    let mut values = Vec::new();
    let mut cursor = 0;
    while let Some(open) = find_open_tag(&lower, cursor, tag) {
        let Some(relative_start) = lower[open..].find('>') else {
            break;
        };
        let start = open + relative_start + 1;
        let Some(relative_end) = lower[start..].find(&close_marker) else {
            break;
        };
        let end = start + relative_end;
        values.push(&html[start..end]);
        cursor = end + close_marker.len();
    }
    values
}

fn row_cells(row: &str) -> Vec<&str> {
    let lower = row.to_ascii_lowercase();
    let mut cells = Vec::new();
    let mut cursor = 0;
    while cursor < row.len() {
        let td = find_open_tag(&lower, cursor, "td");
        let th = find_open_tag(&lower, cursor, "th");
        let Some((open, tag)) = (match (td, th) {
            (None, None) => None,
            (Some(td), None) => Some((td, "td")),
            (None, Some(th)) => Some((th, "th")),
            (Some(td), Some(th)) if td < th => Some((td, "td")),
            (Some(_td), Some(th)) => Some((th, "th")),
        }) else {
            break;
        };
        let Some(relative_start) = lower[open..].find('>') else {
            break;
        };
        let start = open + relative_start + 1;
        let close_marker = format!("</{tag}>");
        let Some(relative_end) = lower[start..].find(&close_marker) else {
            break;
        };
        let end = start + relative_end;
        cells.push(&row[start..end]);
        cursor = end + close_marker.len();
    }
    cells
}

fn clean_html_text(value: &str) -> String {
    let mut text = String::new();
    let mut in_tag = false;
    for character in value.chars() {
        match character {
            '<' => {
                in_tag = true;
                text.push(' ');
            }
            '>' => in_tag = false,
            character if !in_tag => text.push(character),
            _ => {}
        }
    }
    let decoded = text
        .replace("&nbsp;", " ")
        .replace("&#39;", "'")
        .replace("&#x27;", "'")
        .replace("&quot;", "\"")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&amp;", "&");
    decoded
        .split_whitespace()
        .filter(|token| !matches!(*token, "上报纠错" | "Ping"))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::parse_ipshudi_html;

    #[test]
    fn parses_location_and_isp_from_the_provider_table() {
        let html = r#"
            <table><tr><td>归属地</td><td>中国 北京市</td></tr>
            <tr><td>运营商</td><td>中国电信 <a>Ping</a></td></tr></table>
        "#;
        let result = parse_ipshudi_html(html.as_bytes(), "8.8.8.8".parse().expect("valid IP"))
            .expect("provider table should parse");
        assert_eq!(result.country.as_deref(), Some("中国 北京市"));
        assert_eq!(result.isp.as_deref(), Some("中国电信"));
    }

    #[test]
    fn parses_th_td_rows_multiple_tables_and_preserves_ping_inside_isp_name() {
        let html = r#"
            <table class="nav"><thead><tr><th>导航</th></tr></thead></table>
            <table class="result">
                <tr><th>归属地：</th><td>中国 上海市</td></tr>
                <tr><th>运营商：</th><td>PingAn Cloud <a>Ping</a> <a>上报纠错</a></td></tr>
            </table>
        "#;
        let result = parse_ipshudi_html(html.as_bytes(), "1.1.1.1".parse().expect("valid IP"))
            .expect("second table with th+td rows should parse");
        assert_eq!(result.country.as_deref(), Some("中国 上海市"));
        assert_eq!(result.isp.as_deref(), Some("PingAn Cloud"));
    }
}
