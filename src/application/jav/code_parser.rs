use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

/// High-level catalog family used to select the source priority chain.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CodeFamily {
    /// Standard Japanese censored releases (e.g. `SSIS-001`, `IPX-811`, `ABP-123`).
    Censored,
    /// Uncensored date-based releases (1Pondo, 10Musume, Pacopacomama, Caribbeancom, CaribbeancomPR).
    UncensoredDate,
    /// Other uncensored releases (HEYZO, Tokyo-Hot, etc.).
    UncensoredStudio,
    /// Amateur / MGStage / numeric-prefix releases (`200GANA-2810`, `300MIUM-912`, `SIRO-5001`).
    Amateur,
    /// VR releases (`DSVR-1024`, `SAVR-0312`, `SSVR-001`, `KMVR-888`, etc.).
    Vr,
    /// FC2-PPV releases (`FC2-PPV-1234567`).
    Fc2,
    /// Western studio/date-based releases (`Vixen.24.01.15.Title`, `Brazzers - ...`).
    Western,
    /// Chinese domestic productions (`MD-0123`, `MDSR-0001`, `91CM-215`, `PMX-042`, etc.).
    Domestic,
}

impl CodeFamily {
    pub const fn as_key(self) -> &'static str {
        match self {
            Self::Censored => "censored",
            Self::UncensoredDate => "uncensored_date",
            Self::UncensoredStudio => "uncensored",
            Self::Amateur => "amateur",
            Self::Vr => "vr",
            Self::Fc2 => "fc2",
            Self::Western => "western",
            Self::Domestic => "domestic",
        }
    }
}

/// Official uncensored date-based studio hint extracted from filename or code convention.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UncensoredDateSite {
    OnePondo,
    TenMusume,
    Pacopacomama,
    Caribbeancom,
    CaribbeancomPr,
}

/// Auxiliary filename flags preserved alongside the normalized catalog code.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct CodeFlags {
    pub chinese_subtitle: bool,
    pub uncensored_leak: bool,
    pub four_k: bool,
    pub vr: bool,
    pub part: Option<u8>,
}

/// Normalized catalog code extracted from a raw filename, folder name, or search query.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ParsedCode {
    pub canonical: String,
    pub family: CodeFamily,
    pub prefix: String,
    pub number: String,
    pub dmm_cid_candidates: Vec<String>,
    pub date_site_hint: Option<UncensoredDateSite>,
    pub flags: CodeFlags,
}

static AD_DOMAIN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[\s\[\(【_.-])(?:[a-z0-9-]+\.(?:com|net|org|tv|cc|me|xyz|la|vip|top|info|club|tw|jp|co|ws|sx|live|pro|site|pw|to|gg|io|cn|uk|de|ru))[@_\-\s]*")
        .unwrap_or_else(|_| unreachable!())
});
static BRACKET_AD_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)[\[\(【][^\]\)】]{1,40}(?:\.com|\.net|\.tv|\.cc|\.la|\.me|thz|sis001|1024|98t|sehuatang|javdb|javbus|hhd800|fhd|uhd|4k|1080p|720p|2160p|hevc|x265|h265|h264|aac|mp4|mkv)[^\]\)】]*[\]\)】]")
        .unwrap_or_else(|_| unreachable!())
});
static EXT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)\.(?:mp4|mkv|avi|wmv|mov|flv|ts|m2ts|iso|strm|rmvb|webm|m4v)$")
        .unwrap_or_else(|_| unreachable!())
});
static SUB_FLAG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?i)(?:[-_.\s](?:c|ch|chs|cht|zh|sub|uc|cu)(?:$|[-_.\s\.\[\(])|中文字幕|中字|字幕版)",
    )
    .unwrap_or_else(|_| unreachable!())
});
static LEAK_FLAG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:[-_.\s](?:u|uc|cu|uncensored|leak|leaked)(?:$|[-_.\s])|无码破解|無碼破解|无码流出|破解版)")
        .unwrap_or_else(|_| unreachable!())
});
static FOUR_K_FLAG_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:[-_.\s\[]|^)(?:4k|2160p|uhd)(?:$|[-_.\s\]])")
        .unwrap_or_else(|_| unreachable!())
});
static PART_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:[-_.\s])(?:cd|part|disc|pt)[-_\s]?([1-9])(?:$|[-_.\s])")
        .unwrap_or_else(|_| unreachable!())
});

// Specific family regexes
static FC2_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])fc2[-_\s]*(?:ppv[-_\s]*)?(\d{5,8})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static HEYZO_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])heyzo[-_\s]*(?:hd[-_\s]*)?(\d{4})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static TOKYO_HOT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(?:tokyo[-_\s]?hot[-_\s]*)?([nk])[-_]?(\d{4})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static AMATEUR_NUMERIC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(\d{3}[a-z]{3,5})[-_\s]?(\d{2,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static AMATEUR_LABEL_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(siro|luxu|gana|mium|ara|ntk|maan|orec|dcv|jac|sth|scute|ore|garea|cute|sweet|hoi|simm|abw|aka|bgn|chn|dtt|ezd|fch|gvg|hnd|inst|jbs|kbi|lulu|mgt|nnp|oae|pre|sqte)[-_\s]?(\d{3,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static DOMESTIC_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(91cm|91kcm|91ycm|91fhm|91tcm|91bcm|mdsr|mdwp|mdx|mky|msd|mhg|mdag|mdht|md|pmc|pmx|pm|tmw|tmq|tmg|tm|xktc|xkqp|xkty|xkga|xk|gdcm|ras|idg|cus|szl|jdsy|lsj|dd|qx|rs|wm|tx|hj|xhx)[-_\s]?(\d{2,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static DATE_UNCENSORED_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^0-9])(\d{6})([-_])(\d{2,3})(?:$|[^0-9])").unwrap_or_else(|_| unreachable!())
});
static MIXED_PREFIX_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])(t28|s2mbd|s2m|cwpbd|lafbd|skyhd|mkbd|mcb3d|s2m|r18|3dsavr|1dandy|1stars)[-_\s]?(\d{2,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static STANDARD_HYPHEN_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])([a-z]{2,6})[-_\s]+0*(\d{2,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static STANDARD_COMPACT_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)(?:^|[^a-z0-9])([a-z]{2,6})(\d{3,5})(?:$|[^0-9])")
        .unwrap_or_else(|_| unreachable!())
});
static WESTERN_DATE_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^([a-z][a-z0-9\s._-]{2,28}?)[\s._-]+(\d{2,4})[\s._-](\d{2})[\s._-](\d{2})[\s._-]+(.+)$")
        .unwrap_or_else(|_| unreachable!())
});

const VR_PREFIXES: &[&str] = &[
    "DSVR", "SAVR", "SSVR", "KMVR", "VRTM", "CRVR", "EXVR", "WVR", "CBIKMV", "KAVR", "KBVR",
    "MDVR", "NHVR", "OVVR", "PAVR", "PRVR", "SIVR", "SPVR", "TPVR", "URVR", "WPAVR", "MIVR",
    "IPVR", "EBVR", "CAWDVR", "JUQVR", "PREDVR", "AVVR", "BVR", "VRKM",
];

const AMATEUR_PREFIXES: &[&str] = &[
    "SIRO", "LUXU", "GANA", "MIUM", "ARA", "NTK", "MAAN", "OREC", "DCV", "JAC", "STH", "SCUTE",
    "GAREA", "HOI", "SIMM", "ORE", "MGT", "SQTE",
];

const WESTERN_STUDIOS: &[&str] = &[
    "brazzers",
    "vixen",
    "blacked",
    "blackedraw",
    "tushy",
    "tushyraw",
    "deeper",
    "slayed",
    "naughtyamerica",
    "naughty america",
    "evilangel",
    "evil angel",
    "realitykings",
    "reality kings",
    "bangbros",
    "mofos",
    "babes",
    "legalporno",
    "julesjordan",
    "teamskeet",
    "twistys",
    "puretaboo",
    "adulttime",
    "bellesa",
    "metart",
    "hegre",
    "x-art",
    "xart",
    "dorcelclub",
    "digitalplayground",
    "wicked",
    "kink",
    "sexart",
    "nubilefilms",
    "joymii",
    "wowgirls",
    "fakehub",
    "publicagent",
    "propertysex",
    "mypervyfamily",
    "familystrokes",
    "brazzersexxtra",
];

const NON_JAV_COMMON_WORDS: &[&str] = &[
    "THE", "AND", "FOR", "NEW", "OLD", "BIG", "HOT", "SEX", "XXX", "DVD", "WEB", "RIP", "HDTV",
    "BLURAY", "BDRIP", "X264", "X265", "H264", "H265", "HEVC", "AAC", "MP4", "MKV", "AVI", "PART",
    "DISC", "FULL", "CLIP", "DEMO", "TEST", "DUNE", "STAR", "WARS", "LOVE", "LIFE", "FILM",
    "MOVIE", "SHOW", "EPISODE", "SEASON",
];

/// Parses a catalog code from raw filename / query, optionally recovering a year-stripped
/// 4-digit sequence number (`SSIS` + `year = 2024` -> `SSIS-2024`).
pub fn parse_code(
    raw_input: &str,
    query_fallback: Option<&str>,
    year: Option<i32>,
) -> Option<ParsedCode> {
    if let Some(parsed) = parse_single_input(raw_input) {
        return Some(parsed);
    }
    if let Some(query) = query_fallback {
        if let Some(parsed) = parse_single_input(query) {
            return Some(parsed);
        }
        // Recovery when an older host or caller split `SSIS-2024` into `query = "SSIS", year = 2024`.
        if let Some(year_val) = year
            && (1900..=2099).contains(&year_val)
        {
            let trimmed = query.trim();
            if is_plain_alpha_prefix(trimmed) {
                let reconstructed = format!("{}-{year_val}", trimmed.to_ascii_uppercase());
                if let Some(parsed) = parse_single_input(&reconstructed) {
                    return Some(parsed);
                }
            }
        }
    }
    None
}

fn is_plain_alpha_prefix(value: &str) -> bool {
    (2..=6).contains(&value.len())
        && value.bytes().all(|b| b.is_ascii_alphabetic())
        && !NON_JAV_COMMON_WORDS
            .iter()
            .any(|word| value.eq_ignore_ascii_case(word))
}

fn parse_single_input(raw: &str) -> Option<ParsedCode> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    let flags = extract_flags(trimmed);
    let cleaned = sanitize_input(trimmed);
    if cleaned.is_empty() {
        return None;
    }

    // 1. FC2
    if let Some(caps) = FC2_RE.captures(&cleaned) {
        let num = caps.get(1)?.as_str().to_owned();
        let canonical = format!("FC2-PPV-{num}");
        return Some(ParsedCode {
            canonical,
            family: CodeFamily::Fc2,
            prefix: "FC2-PPV".to_owned(),
            number: num,
            dmm_cid_candidates: Vec::new(),
            date_site_hint: None,
            flags,
        });
    }

    // 2. HEYZO
    if let Some(caps) = HEYZO_RE.captures(&cleaned) {
        let num = caps.get(1)?.as_str().to_owned();
        let canonical = format!("HEYZO-{num}");
        return Some(ParsedCode {
            canonical,
            family: CodeFamily::UncensoredStudio,
            prefix: "HEYZO".to_owned(),
            number: num,
            dmm_cid_candidates: Vec::new(),
            date_site_hint: None,
            flags,
        });
    }

    // 3. Amateur numeric-prefix codes (e.g. 200GANA-2810, 300MIUM-912, 259LUXU-1420)
    if let Some(caps) = AMATEUR_NUMERIC_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        let raw_num = caps.get(2)?.as_str();
        let num = pad_number(raw_num, 3);
        let canonical = format!("{prefix}-{num}");
        let dmm_cids = build_dmm_cids(&prefix, raw_num);
        return Some(ParsedCode {
            canonical,
            family: CodeFamily::Amateur,
            prefix,
            number: num,
            dmm_cid_candidates: dmm_cids,
            date_site_hint: None,
            flags,
        });
    }

    // 4. Domestic Chinese studios (MD-0123, MDSR-0001, 91CM-215, PMC-123, etc.)
    if let Some(caps) = DOMESTIC_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        let raw_num = caps.get(2)?.as_str();
        let num = if raw_num.len() >= 3 {
            raw_num.to_owned()
        } else {
            pad_number(raw_num, 3)
        };
        let canonical = format!("{prefix}-{num}");
        return Some(ParsedCode {
            canonical,
            family: CodeFamily::Domestic,
            prefix,
            number: num,
            dmm_cid_candidates: Vec::new(),
            date_site_hint: None,
            flags,
        });
    }

    // 5. Uncensored date-based codes (010120-001, 010120_001, 123123-01)
    if let Some(caps) = DATE_UNCENSORED_RE.captures(&cleaned) {
        let date_part = caps.get(1)?.as_str();
        let sep = caps.get(2)?.as_str();
        let seq_part = caps.get(3)?.as_str();
        if looks_like_mmddyy(date_part) {
            let hint = detect_uncensored_date_site(&cleaned, sep, seq_part);
            let canonical_sep = match hint {
                Some(UncensoredDateSite::OnePondo)
                | Some(UncensoredDateSite::TenMusume)
                | Some(UncensoredDateSite::Pacopacomama)
                | Some(UncensoredDateSite::CaribbeancomPr) => "_",
                Some(UncensoredDateSite::Caribbeancom) => "-",
                None => sep,
            };
            let canonical = format!("{date_part}{canonical_sep}{seq_part}");
            return Some(ParsedCode {
                canonical,
                family: CodeFamily::UncensoredDate,
                prefix: date_part.to_owned(),
                number: seq_part.to_owned(),
                dmm_cid_candidates: Vec::new(),
                date_site_hint: hint,
                flags,
            });
        }
    }

    // 6. Western studio + date or explicit known Western studio name
    if let Some(western) = parse_western(&cleaned, &flags) {
        return Some(western);
    }

    // 7. Mixed alphanumeric prefixes (T28-612, S2MBD-045, 3DSAVR-123)
    if let Some(caps) = MIXED_PREFIX_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        let raw_num = caps.get(2)?.as_str();
        let num = pad_number(raw_num, 3);
        let family = if is_vr_prefix(&prefix) || flags.vr {
            CodeFamily::Vr
        } else if matches!(
            prefix.as_str(),
            "S2MBD" | "S2M" | "CWPBD" | "LAFBD" | "SKYHD" | "MKBD" | "MCB3D"
        ) {
            CodeFamily::UncensoredStudio
        } else {
            CodeFamily::Censored
        };
        let canonical = format!("{prefix}-{num}");
        let dmm_cids = build_dmm_cids(&prefix, raw_num);
        return Some(ParsedCode {
            canonical,
            family,
            prefix,
            number: num,
            dmm_cid_candidates: dmm_cids,
            date_site_hint: None,
            flags,
        });
    }

    // 8. Tokyo-Hot (n1234 / k1234) — only when explicitly hinted or standalone token
    if has_tokyo_hot_hint(&cleaned)
        && let Some(caps) = TOKYO_HOT_RE.captures(&cleaned)
    {
        let letter = caps.get(1)?.as_str().to_ascii_lowercase();
        let num = caps.get(2)?.as_str().to_owned();
        let canonical = format!("{letter}{num}");
        return Some(ParsedCode {
            canonical,
            family: CodeFamily::UncensoredStudio,
            prefix: "TOKYO-HOT".to_owned(),
            number: format!("{letter}{num}"),
            dmm_cid_candidates: Vec::new(),
            date_site_hint: None,
            flags,
        });
    }

    // 9. Named amateur prefixes (SIRO-5001, GANA-2810, MIUM-912, LUXU-1420)
    if let Some(caps) = AMATEUR_LABEL_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        if AMATEUR_PREFIXES.contains(&prefix.as_str()) {
            let raw_num = caps.get(2)?.as_str();
            let num = pad_number(raw_num, 3);
            let canonical = format!("{prefix}-{num}");
            let dmm_cids = build_dmm_cids(&prefix, raw_num);
            return Some(ParsedCode {
                canonical,
                family: CodeFamily::Amateur,
                prefix,
                number: num,
                dmm_cid_candidates: dmm_cids,
                date_site_hint: None,
                flags,
            });
        }
    }

    // 10. Standard hyphenated / spaced code (SSIS-001, IPX-811, DSVR-1024, MD-0123, ABP 123)
    if let Some(caps) = STANDARD_HYPHEN_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        if !NON_JAV_COMMON_WORDS.contains(&prefix.as_str()) {
            let raw_num = caps.get(2)?.as_str();
            let num = if (3..=4).contains(&raw_num.len()) {
                raw_num.to_owned()
            } else {
                pad_number(raw_num, 3)
            };
            let family = classify_standard_prefix(&prefix, &flags);
            let canonical = format!("{prefix}-{num}");
            let dmm_cids = build_dmm_cids(&prefix, raw_num);
            return Some(ParsedCode {
                canonical,
                family,
                prefix,
                number: num,
                dmm_cid_candidates: dmm_cids,
                date_site_hint: None,
                flags,
            });
        }
    }

    // 11. Standard compact code without separator (SSIS001, IPX00811)
    if let Some(caps) = STANDARD_COMPACT_RE.captures(&cleaned) {
        let prefix = caps.get(1)?.as_str().to_ascii_uppercase();
        if !NON_JAV_COMMON_WORDS.contains(&prefix.as_str()) {
            let raw_num = caps.get(2)?.as_str();
            let trimmed_num = raw_num.trim_start_matches('0');
            let effective = if trimmed_num.is_empty() {
                "0"
            } else {
                trimmed_num
            };
            if effective.len() <= 5 {
                let num = pad_number(effective, 3);
                let family = classify_standard_prefix(&prefix, &flags);
                let canonical = format!("{prefix}-{num}");
                let dmm_cids = build_dmm_cids(&prefix, effective);
                return Some(ParsedCode {
                    canonical,
                    family,
                    prefix,
                    number: num,
                    dmm_cid_candidates: dmm_cids,
                    date_site_hint: None,
                    flags,
                });
            }
        }
    }

    None
}

fn parse_western(cleaned: &str, flags: &CodeFlags) -> Option<ParsedCode> {
    let lower = cleaned.to_ascii_lowercase();
    if let Some(caps) = WESTERN_DATE_RE.captures(cleaned) {
        let studio_raw = caps.get(1)?.as_str().trim();
        let studio_norm = studio_raw
            .to_ascii_lowercase()
            .replace(['.', '_', '-'], " ");
        if WESTERN_STUDIOS.iter().any(|studio| {
            studio_norm == *studio || studio_norm.replace(' ', "") == studio.replace(' ', "")
        }) {
            let yy = caps.get(2)?.as_str();
            let mm = caps.get(3)?.as_str();
            let dd = caps.get(4)?.as_str();
            let rest = caps
                .get(5)?
                .as_str()
                .replace(['.', '_'], " ")
                .trim()
                .to_owned();
            let studio_clean = studio_raw.replace(['.', '_'], " ").trim().to_owned();
            let date_str = if yy.len() == 2 {
                format!("20{yy}-{mm}-{dd}")
            } else {
                format!("{yy}-{mm}-{dd}")
            };
            let canonical = format!("{studio_clean} {date_str} {rest}");
            return Some(ParsedCode {
                canonical,
                family: CodeFamily::Western,
                prefix: studio_clean,
                number: date_str,
                dmm_cid_candidates: Vec::new(),
                date_site_hint: None,
                flags: flags.clone(),
            });
        }
    }

    // Explicit studio prefix without date: `Brazzers - Scene Title`
    for studio in WESTERN_STUDIOS {
        if let Some(after) = lower.strip_prefix(studio)
            && (after.starts_with(" - ") || after.starts_with('.') || after.starts_with('_'))
        {
            let rest = cleaned[studio.len()..]
                .trim_start_matches([' ', '-', '.', '_'])
                .replace(['.', '_'], " ")
                .trim()
                .to_owned();
            if rest.len() >= 3 {
                let studio_title = (*studio).to_owned();
                let canonical = format!("{studio_title} {rest}");
                return Some(ParsedCode {
                    canonical,
                    family: CodeFamily::Western,
                    prefix: studio_title,
                    number: rest,
                    dmm_cid_candidates: Vec::new(),
                    date_site_hint: None,
                    flags: flags.clone(),
                });
            }
        }
    }
    None
}

fn sanitize_input(raw: &str) -> String {
    let mut s = raw.trim().to_owned();
    // Strip path components if any were accidentally passed.
    if let Some((_, file_name)) = s.rsplit_once(['/', '\\']) {
        s = file_name.to_owned();
    }
    s = EXT_RE.replace(&s, "").into_owned();
    s = BRACKET_AD_RE.replace_all(&s, " ").into_owned();
    s = AD_DOMAIN_RE.replace_all(&s, " ").into_owned();
    s.trim().to_owned()
}

fn extract_flags(raw: &str) -> CodeFlags {
    let lower = raw.to_ascii_lowercase();
    let part = PART_RE
        .captures(raw)
        .and_then(|caps| caps.get(1))
        .and_then(|m| m.as_str().parse::<u8>().ok());
    let vr = lower.contains("vr")
        && (lower.contains("-vr")
            || lower.contains("_vr")
            || lower.contains(" vr")
            || VR_PREFIXES
                .iter()
                .any(|prefix| lower.contains(&prefix.to_ascii_lowercase())));
    CodeFlags {
        chinese_subtitle: SUB_FLAG_RE.is_match(raw),
        uncensored_leak: LEAK_FLAG_RE.is_match(raw),
        four_k: FOUR_K_FLAG_RE.is_match(raw),
        vr,
        part,
    }
}

fn classify_standard_prefix(prefix: &str, flags: &CodeFlags) -> CodeFamily {
    if is_vr_prefix(prefix) || flags.vr {
        CodeFamily::Vr
    } else if AMATEUR_PREFIXES.contains(&prefix) {
        CodeFamily::Amateur
    } else {
        CodeFamily::Censored
    }
}

fn is_vr_prefix(prefix: &str) -> bool {
    VR_PREFIXES.contains(&prefix) || (prefix.len() >= 4 && prefix.ends_with("VR"))
}

fn looks_like_mmddyy(six_digits: &str) -> bool {
    if six_digits.len() != 6 || !six_digits.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    let first: u32 = six_digits[0..2].parse().unwrap_or(0);
    let second: u32 = six_digits[2..4].parse().unwrap_or(0);
    // Accept both MMDDYY (Japanese uncensored standard) and YYMMDD.
    let mmdd = (1..=12).contains(&first) && (1..=31).contains(&second);
    let yymm = (1..=12).contains(&second);
    mmdd || yymm
}

fn detect_uncensored_date_site(cleaned: &str, sep: &str, seq: &str) -> Option<UncensoredDateSite> {
    let lower = cleaned.to_ascii_lowercase();
    if lower.contains("1pon") || lower.contains("一本道") {
        return Some(UncensoredDateSite::OnePondo);
    }
    if lower.contains("10mu") || lower.contains("天然") {
        return Some(UncensoredDateSite::TenMusume);
    }
    if lower.contains("paco") || lower.contains("パコ") {
        return Some(UncensoredDateSite::Pacopacomama);
    }
    if lower.contains("caribpr") || lower.contains("加勒比pr") {
        return Some(UncensoredDateSite::CaribbeancomPr);
    }
    if lower.contains("carib") || lower.contains("加勒比") {
        return Some(UncensoredDateSite::Caribbeancom);
    }
    if sep == "-" && seq.len() == 3 {
        return Some(UncensoredDateSite::Caribbeancom);
    }
    if sep == "_" && seq.len() == 2 {
        return Some(UncensoredDateSite::TenMusume);
    }
    None
}

fn has_tokyo_hot_hint(cleaned: &str) -> bool {
    let lower = cleaned.to_ascii_lowercase();
    lower.contains("tokyo")
        || lower.contains("東熱")
        || lower.contains("东热")
        || (cleaned.len() == 5
            && matches!(cleaned.as_bytes().first(), Some(b'n' | b'N' | b'k' | b'K'))
            && cleaned[1..].bytes().all(|b| b.is_ascii_digit()))
}

fn pad_number(raw: &str, min_width: usize) -> String {
    let stripped = raw.trim_start_matches('0');
    let stripped = if stripped.is_empty() { "0" } else { stripped };
    if stripped.len() >= min_width {
        stripped.to_owned()
    } else {
        format!("{stripped:0>min_width$}")
    }
}

/// Builds DMM content-id (`cid`) candidates for a prefix + numeric sequence.
///
/// DMM uses zero-padded 5-digit numbers (`ssis00001`), sometimes 3-digit (`ssis001`),
/// and occasionally studio prefixes (`118abp00123` / `h_123abc00001`).
pub fn build_dmm_cids(prefix: &str, raw_num: &str) -> Vec<String> {
    let lower_prefix = prefix.to_ascii_lowercase();
    let stripped = raw_num.trim_start_matches('0');
    let stripped = if stripped.is_empty() { "0" } else { stripped };
    let mut out = Vec::with_capacity(3);
    let pad5 = if stripped.len() >= 5 {
        stripped.to_owned()
    } else {
        format!("{stripped:0>5}")
    };
    let pad3 = pad_number(stripped, 3);
    out.push(format!("{lower_prefix}{pad5}"));
    let short_cid = format!("{lower_prefix}{pad3}");
    if !out.contains(&short_cid) {
        out.push(short_cid);
    }
    let raw_cid = format!("{lower_prefix}{raw_num}");
    if !out.contains(&raw_cid) {
        out.push(raw_cid);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_censored_codes_and_flags() {
        let parsed = parse_code("hhd800.com@SSIS-001-C.mp4", None, None).expect("SSIS-001");
        assert_eq!(parsed.canonical, "SSIS-001");
        assert_eq!(parsed.family, CodeFamily::Censored);
        assert!(parsed.flags.chinese_subtitle);
        assert!(!parsed.flags.uncensored_leak);
        assert_eq!(parsed.dmm_cid_candidates[0], "ssis00001");

        let compact = parse_code("IPX00811_4K_UC.mkv", None, None).expect("IPX-811");
        assert_eq!(compact.canonical, "IPX-811");
        assert_eq!(compact.family, CodeFamily::Censored);
        assert!(compact.flags.four_k);
        assert!(compact.flags.chinese_subtitle);
        assert!(compact.flags.uncensored_leak);

        let multipart = parse_code("[Thz.la]ABP-123-CD2.strm", None, None).expect("ABP-123");
        assert_eq!(multipart.canonical, "ABP-123");
        assert_eq!(multipart.flags.part, Some(2));

        let year_like = parse_code("SSIS-2024.mp4", None, None).expect("SSIS-2024");
        assert_eq!(year_like.canonical, "SSIS-2024");
        assert_eq!(year_like.number, "2024");
    }

    #[test]
    fn recovers_year_split_catalog_code_from_query_and_year() {
        let recovered = parse_code("SSIS", Some("SSIS"), Some(2024)).expect("recovered SSIS-2024");
        assert_eq!(recovered.canonical, "SSIS-2024");
        assert_eq!(recovered.family, CodeFamily::Censored);

        // Normal movie names must not be mis-parsed as JAV codes.
        assert!(parse_code("Dune", Some("Dune"), Some(2021)).is_none());
        assert!(parse_code("The Matrix (1999).mkv", None, Some(1999)).is_none());
    }

    #[test]
    fn parses_fc2_codes() {
        for sample in [
            "FC2-PPV-1234567.mp4",
            "fc2_ppv_1234567_C.mkv",
            "FC2-1234567.strm",
            "FC2PPV1234567.mp4",
        ] {
            let parsed = parse_code(sample, None, None).expect(sample);
            assert_eq!(parsed.canonical, "FC2-PPV-1234567");
            assert_eq!(parsed.family, CodeFamily::Fc2);
            assert_eq!(parsed.number, "1234567");
        }
    }

    #[test]
    fn parses_amateur_codes() {
        let gana = parse_code("200GANA-2810.mp4", None, None).expect("200GANA-2810");
        assert_eq!(gana.canonical, "200GANA-2810");
        assert_eq!(gana.family, CodeFamily::Amateur);

        let mium = parse_code("300MIUM-912-C.strm", None, None).expect("300MIUM-912");
        assert_eq!(mium.canonical, "300MIUM-912");
        assert_eq!(mium.family, CodeFamily::Amateur);

        let siro = parse_code("SIRO-5001.mkv", None, None).expect("SIRO-5001");
        assert_eq!(siro.canonical, "SIRO-5001");
        assert_eq!(siro.family, CodeFamily::Amateur);
    }

    #[test]
    fn parses_uncensored_date_and_studio_codes() {
        let pondo = parse_code("1pondo_010120_001.mp4", None, None).expect("1pondo");
        assert_eq!(pondo.canonical, "010120_001");
        assert_eq!(pondo.family, CodeFamily::UncensoredDate);
        assert_eq!(pondo.date_site_hint, Some(UncensoredDateSite::OnePondo));

        let carib = parse_code("010120-001-carib.mkv", None, None).expect("carib");
        assert_eq!(carib.canonical, "010120-001");
        assert_eq!(carib.family, CodeFamily::UncensoredDate);
        assert_eq!(carib.date_site_hint, Some(UncensoredDateSite::Caribbeancom));

        let musume = parse_code("10musume_051221_01.mp4", None, None).expect("10musume");
        assert_eq!(musume.canonical, "051221_01");
        assert_eq!(musume.family, CodeFamily::UncensoredDate);
        assert_eq!(musume.date_site_hint, Some(UncensoredDateSite::TenMusume));

        let paco = parse_code("pacopacomama_082221_123.mp4", None, None).expect("paco");
        assert_eq!(paco.date_site_hint, Some(UncensoredDateSite::Pacopacomama));

        let heyzo = parse_code("HEYZO-1234.mp4", None, None).expect("heyzo");
        assert_eq!(heyzo.canonical, "HEYZO-1234");
        assert_eq!(heyzo.family, CodeFamily::UncensoredStudio);

        let tokyohot = parse_code("Tokyo-Hot-n1234.mp4", None, None).expect("tokyo-hot");
        assert_eq!(tokyohot.canonical, "n1234");
        assert_eq!(tokyohot.family, CodeFamily::UncensoredStudio);
    }

    #[test]
    fn parses_vr_domestic_mixed_and_western_codes() {
        let vr = parse_code("DSVR-1024.mp4", None, None).expect("DSVR-1024");
        assert_eq!(vr.canonical, "DSVR-1024");
        assert_eq!(vr.family, CodeFamily::Vr);

        let ssvr = parse_code("SSVR-001.mp4", None, None).expect("SSVR-001");
        assert_eq!(ssvr.family, CodeFamily::Vr);

        let md = parse_code("MD-0123.mp4", None, None).expect("MD-0123");
        assert_eq!(md.canonical, "MD-0123");
        assert_eq!(md.family, CodeFamily::Domestic);

        let cm91 = parse_code("91CM-215.mp4", None, None).expect("91CM-215");
        assert_eq!(cm91.canonical, "91CM-215");
        assert_eq!(cm91.family, CodeFamily::Domestic);

        let t28 = parse_code("T28-612.mkv", None, None).expect("T28-612");
        assert_eq!(t28.canonical, "T28-612");
        assert_eq!(t28.family, CodeFamily::Censored);

        let western =
            parse_code("Vixen.24.01.15.Sample.Scene.1080p.mp4", None, None).expect("western");
        assert_eq!(western.family, CodeFamily::Western);
        assert_eq!(western.number, "2024-01-15");
    }
}
