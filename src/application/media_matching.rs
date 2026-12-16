use std::path::Path;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MediaKind {
    Movie,
    Series,
    Episode,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedMediaName {
    pub title: String,
    pub sort_title: String,
    pub production_year: Option<i32>,
    pub season: Option<u32>,
    pub episode: Option<u32>,
    pub absolute_number: Option<u32>,
    pub edition_name: Option<String>,
    pub quality_label: Option<String>,
}

const MEDIA_FILE_EXTENSIONS: &[&str] = &[
    "mkv", "mp4", "avi", "mov", "wmv", "flv", "ts", "m2ts", "mts", "webm", "m4v", "strm", "iso",
    "rmvb", "rm", "mpg", "mpeg", "vob", "ogm", "ogv", "3gp", "f4v", "asf", "divx", "nfo",
];

fn strip_path_and_media_extension(input: &str) -> &str {
    let trimmed = input.trim();
    let file_name = if trimmed.contains('/') || trimmed.contains('\\') {
        Path::new(trimmed)
            .file_name()
            .and_then(|value| value.to_str())
            .unwrap_or(trimmed)
    } else {
        trimmed
    };
    if let Some((stem, ext)) = file_name.rsplit_once('.') {
        if !stem.trim().is_empty()
            && MEDIA_FILE_EXTENSIONS
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
        {
            return stem.trim();
        }
    }
    file_name.trim()
}

fn strip_provider_id_tags(input: &str) -> String {
    let chars: Vec<char> = input.chars().collect();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < chars.len() {
        let open = chars[i];
        let close = match open {
            '[' => Some(']'),
            '{' => Some('}'),
            '(' => Some(')'),
            '【' => Some('】'),
            '（' => Some('）'),
            _ => None,
        };
        if let Some(close_ch) = close {
            if let Some(rel_end) = chars[i + 1..].iter().position(|&c| c == close_ch) {
                let inner: String = chars[i + 1..i + 1 + rel_end].iter().collect();
                if is_provider_id_tag(&inner) {
                    out.push(' ');
                    i += rel_end + 2;
                    continue;
                }
            }
        }
        out.push(open);
        i += 1;
    }
    out
}

fn is_provider_id_tag(inner: &str) -> bool {
    let lowered = inner.trim().to_ascii_lowercase();
    [
        "tmdbid=",
        "tmdb=",
        "tmdb-",
        "imdbid=",
        "imdb=",
        "imdb-",
        "tvdbid=",
        "tvdb=",
        "tvdb-",
        "doubanid=",
        "douban=",
        "douban-",
        "traktid=",
        "trakt=",
        "trakt-",
    ]
    .iter()
    .any(|prefix| lowered.starts_with(prefix))
}

pub fn parse_media_name(input: &str, kind: MediaKind) -> Option<ParsedMediaName> {
    let stem = strip_path_and_media_extension(input);
    if stem.is_empty() {
        return None;
    }
    let without_tags = strip_provider_id_tags(stem);
    let normalized = normalize_separators(&without_tags);
    let words = normalized.split_whitespace().collect::<Vec<_>>();
    if words.is_empty() {
        return None;
    }
    let year_index = find_production_year_index(&words);
    let production_year = year_index.and_then(|idx| parse_year(words[idx]));
    let (season, episode) = extract_sequence(&normalized);
    let edition_name = parse_edition_name(&words);
    let quality_label = parse_quality_label(&words);
    let title_input = if matches!(kind, MediaKind::Movie) {
        year_index
            .filter(|&index| index > 0)
            .map(|index| words[..index].join(" "))
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| normalized.clone())
    } else {
        normalized.clone()
    };
    let strip_year = year_index.filter(|&idx| idx > 0).and(production_year);
    let mut title = clean_title_with_metadata(&title_input, strip_year, season, episode);
    if title.is_empty() {
        title = words.join(" ");
    }
    if matches!(kind, MediaKind::Movie) {
        if let Some(edition) = edition_name.as_deref() {
            title = format!("{title} ({edition})");
        }
    }
    Some(ParsedMediaName {
        sort_title: title.to_lowercase(),
        title,
        production_year,
        season,
        episode,
        absolute_number: None,
        edition_name,
        quality_label,
    })
}

pub fn has_multi_part_marker(input: &str) -> bool {
    let stem = strip_path_and_media_extension(input);
    if stem.is_empty() {
        return false;
    }
    normalize_separators(stem)
        .split_whitespace()
        .any(is_multi_part_marker)
}

pub fn clean_title(value: &str) -> String {
    let stem = strip_path_and_media_extension(value);
    if stem.is_empty() {
        return String::new();
    }
    let without_tags = strip_provider_id_tags(stem);
    let normalized = normalize_separators(&without_tags);
    let words = normalized.split_whitespace().collect::<Vec<_>>();
    if words.is_empty() {
        return String::new();
    }
    let year_index = find_production_year_index(&words);
    let strip_year = year_index
        .filter(|&idx| idx > 0)
        .and_then(|idx| parse_year(words[idx]));
    let (season, episode) = extract_sequence(&normalized);
    let cleaned = clean_title_with_metadata(&normalized, strip_year, season, episode);
    if cleaned.is_empty() {
        words.join(" ")
    } else {
        cleaned
    }
}

pub fn title_candidates(title: &str) -> Vec<String> {
    let title = clean_title(title);
    if title.is_empty() {
        return Vec::new();
    }
    let mut candidates = vec![title.clone()];
    if let Some(stripped) = strip_trailing_season_number(&title) {
        candidates.push(stripped);
    }
    let cjk = title
        .chars()
        .filter(|character| is_cjk(*character) || character.is_ascii_digit())
        .collect::<String>();
    if !cjk.is_empty() && cjk != title {
        candidates.push(cjk);
    }
    let latin = title
        .split_whitespace()
        .map(|word| {
            word.chars()
                .filter(|character| character.is_ascii_alphanumeric())
                .collect::<String>()
        })
        .filter(|word| {
            word.chars()
                .any(|character| character.is_ascii_alphabetic())
        })
        .collect::<Vec<_>>()
        .join(" ");
    if !latin.is_empty() && latin != title {
        candidates.push(latin);
    }
    candidates.dedup();
    candidates
}

pub fn normalize_title(value: &str) -> String {
    value
        .chars()
        .filter_map(|character| {
            if character.is_alphanumeric() || is_cjk(character) {
                Some(character.to_ascii_lowercase())
            } else {
                None
            }
        })
        .collect()
}

/// 定位作为“发行年份”而非片名本身的年份词索引。
/// 优先取位于片名之后（`index > 0`）的最后一个 1900..=2099 年份词；
/// 仅当整个输入只有单个年份词（如《1917》《2012》）时才返回 `None`，避免把片名清空。
fn find_production_year_index(words: &[&str]) -> Option<usize> {
    if words.len() <= 1 {
        return None;
    }
    words
        .iter()
        .enumerate()
        .skip(1)
        .rev()
        .find_map(|(idx, word)| parse_year(word).map(|_| idx))
}

fn normalize_separators(value: &str) -> String {
    let mut result = String::new();
    let characters = value.chars().collect::<Vec<_>>();
    let mut index = 0;
    while index < characters.len() {
        if let Some(year) = characters.get(index..index + 4).and_then(parse_year_chars)
            && (index == 0 || !characters[index - 1].is_ascii_digit())
            && (index + 4 == characters.len() || !characters[index + 4].is_ascii_digit())
        {
            if !result.ends_with(char::is_whitespace) && !result.is_empty() {
                result.push(' ');
            }
            result.push_str(&year.to_string());
            if index + 4 < characters.len() && !characters[index + 4].is_whitespace() {
                result.push(' ');
            }
            index += 4;
            continue;
        }
        let character = characters[index];
        result.push(match character {
            '.' | '_' | '-' | '(' | ')' | '[' | ']' | '{' | '}' | '（' | '）' | '【' | '】' => {
                ' '
            }
            _ => character,
        });
        index += 1;
    }
    result
}

fn parse_year(word: &str) -> Option<i32> {
    let characters = word.chars().collect::<Vec<_>>();
    parse_year_chars(&characters)
}

fn parse_year_chars(characters: &[char]) -> Option<i32> {
    if characters.len() != 4 || !characters.iter().all(char::is_ascii_digit) {
        return None;
    }
    let year = characters.iter().collect::<String>().parse::<i32>().ok()?;
    (1900..=2099).contains(&year).then_some(year)
}

fn parse_season_or_episode_number(token: &str) -> Option<u32> {
    if let Ok(num) = token.parse::<u32>() {
        return Some(num);
    }
    parse_chinese_numeral(token)
}

fn parse_chinese_numeral(token: &str) -> Option<u32> {
    if token.is_empty() {
        return None;
    }
    let digit = |c: char| -> Option<u32> {
        match c {
            '零' | '〇' => Some(0),
            '一' => Some(1),
            '二' | '两' | '兩' => Some(2),
            '三' => Some(3),
            '四' => Some(4),
            '五' => Some(5),
            '六' => Some(6),
            '七' => Some(7),
            '八' => Some(8),
            '九' => Some(9),
            _ => None,
        }
    };
    let chars: Vec<char> = token.chars().collect();
    if chars.len() == 1 {
        return match chars[0] {
            '十' => Some(10),
            other => digit(other),
        };
    }
    let mut total = 0u32;
    let mut current = 0u32;
    for ch in chars {
        match ch {
            '十' => {
                total += if current == 0 { 10 } else { current * 10 };
                current = 0;
            }
            '百' => {
                total += if current == 0 { 100 } else { current * 100 };
                current = 0;
            }
            other => {
                current = digit(other)?;
            }
        }
    }
    total += current;
    (total > 0).then_some(total)
}

fn is_cjk_numeral_char(c: char) -> bool {
    c.is_ascii_digit()
        || matches!(
            c,
            '零' | '〇'
                | '一'
                | '二'
                | '两'
                | '兩'
                | '三'
                | '四'
                | '五'
                | '六'
                | '七'
                | '八'
                | '九'
                | '十'
                | '百'
        )
}

fn find_chinese_sequence_tokens(value: &str) -> Vec<(usize, usize, u32, char)> {
    let chars: Vec<(usize, char)> = value.char_indices().collect();
    let mut matches = Vec::new();
    let mut i = 0;
    while i < chars.len() {
        if chars[i].1 == '第' {
            let mut j = i + 1;
            while j < chars.len() && chars[j].1.is_whitespace() {
                j += 1;
            }
            let num_start = j;
            while j < chars.len() && is_cjk_numeral_char(chars[j].1) {
                j += 1;
            }
            let num_end = j;
            while j < chars.len() && chars[j].1.is_whitespace() {
                j += 1;
            }
            if num_end > num_start
                && j < chars.len()
                && matches!(chars[j].1, '季' | '集' | '话' | '話')
            {
                let num_text: String = chars[num_start..num_end].iter().map(|(_, c)| *c).collect();
                if let Some(num) = parse_season_or_episode_number(&num_text) {
                    let start_byte = chars[i].0;
                    let end_byte = chars[j].0 + chars[j].1.len_utf8();
                    matches.push((start_byte, end_byte, num, chars[j].1));
                    i = j + 1;
                    continue;
                }
            }
        }
        i += 1;
    }
    matches
}

fn strip_chinese_sequence_markers(value: &str) -> String {
    let matches = find_chinese_sequence_tokens(value);
    if matches.is_empty() {
        return value.to_owned();
    }
    let mut out = String::with_capacity(value.len());
    let mut cursor = 0;
    for (start, end, _, _) in matches {
        if start > cursor {
            out.push_str(&value[cursor..start]);
        }
        out.push(' ');
        cursor = end;
    }
    if cursor < value.len() {
        out.push_str(&value[cursor..]);
    }
    out
}

fn extract_sequence(value: &str) -> (Option<u32>, Option<u32>) {
    for word in value.split_whitespace() {
        if let Some((season, episode)) = parse_compact_sequence(word) {
            return (Some(season), Some(episode));
        }
    }
    let matches = find_chinese_sequence_tokens(value);
    let mut season = None;
    let mut episode = None;
    for (_, _, num, unit) in matches {
        match unit {
            '季' if season.is_none() => season = Some(num),
            '集' | '话' | '話' if episode.is_none() => episode = Some(num),
            _ => {}
        }
    }
    if season.is_none() && episode.is_some() {
        season = Some(1);
    }
    (season, episode)
}

fn parse_compact_sequence(value: &str) -> Option<(u32, u32)> {
    let lowered = value.to_ascii_lowercase();
    let (season_start, separator) = if lowered.starts_with('s') {
        (1, 'e')
    } else {
        (0, 'x')
    };
    let separator_index = lowered[season_start..].find(separator)? + season_start;
    let season = lowered[season_start..separator_index].parse().ok()?;
    let episode = lowered[separator_index + 1..].parse().ok()?;
    Some((season, episode))
}

fn is_two_word_technical_phrase(first: &str, second: &str) -> bool {
    let a = first.to_ascii_lowercase();
    let b = second.to_ascii_lowercase();
    matches!(
        (a.as_str(), b.as_str()),
        ("web", "dl" | "rip")
            | ("h", "264" | "265")
            | ("blu", "ray")
            | ("director" | "directors" | "director's", "cut")
            | ("extended" | "final" | "theatrical" | "unrated", "cut")
            | (
                "extended" | "special" | "ultimate" | "final" | "collectors" | "collector's",
                "edition"
            )
    )
}

fn clean_title_with_metadata(
    value: &str,
    production_year: Option<i32>,
    season: Option<u32>,
    episode: Option<u32>,
) -> String {
    let stripped = strip_chinese_sequence_markers(value);
    let words = stripped.split_whitespace().collect::<Vec<_>>();
    let mut result = Vec::new();
    let mut index = 0;
    let year_text = production_year.map(|year| year.to_string());
    let episode_marker = format_episode_marker(&season, &episode);

    while index < words.len() {
        let word = words[index];
        if parse_compact_sequence(word).is_some() {
            index += 1;
            continue;
        }
        if let Some(&next) = words.get(index + 1) {
            if is_two_word_technical_phrase(word, next) {
                index += 2;
                continue;
            }
        }
        if year_text
            .as_deref()
            .is_some_and(|year| word == year && !result.is_empty())
            || is_technical_word(word)
            || (!episode_marker.is_empty() && word.eq_ignore_ascii_case(&episode_marker))
        {
            index += 1;
            continue;
        }
        result.push(word);
        index += 1;
    }
    result.join(" ")
}

fn format_episode_marker(season: &Option<u32>, episode: &Option<u32>) -> String {
    match (season, episode) {
        (Some(season), Some(episode)) => format!("S{season:02}E{episode:02}"),
        _ => String::new(),
    }
}

fn is_technical_word(value: &str) -> bool {
    let normalized = value.to_ascii_lowercase().replace(' ', "");
    if is_multi_part_marker(&normalized) {
        return true;
    }
    matches!(
        normalized.as_str(),
        "4k" | "8k"
            | "uhd"
            | "2160p"
            | "1080p"
            | "720p"
            | "576p"
            | "480p"
            | "hdr"
            | "hdr10"
            | "hdr10+"
            | "dv"
            | "dovi"
            | "sdr"
            | "webdl"
            | "web-dl"
            | "webrip"
            | "bluray"
            | "blu-ray"
            | "bdrip"
            | "hdtv"
            | "remux"
            | "proper"
            | "repack"
            | "x264"
            | "x265"
            | "h264"
            | "h265"
            | "hevc"
            | "av1"
            | "8bit"
            | "10bit"
            | "aac"
            | "ac3"
            | "ddp"
            | "dts"
            | "truehd"
            | "atmos"
            | "chdweb"
            | "chd"
            | "chs"
            | "cht"
            | "eng"
            | "sub"
            | "subs"
            | "中字"
            | "简繁"
            | "国语"
            | "粤语"
            | "unrated"
            | "remastered"
    )
}

fn is_multi_part_marker(value: &str) -> bool {
    ["cd", "disc", "disk", "part"].iter().any(|prefix| {
        value
            .strip_prefix(prefix)
            .is_some_and(|suffix| !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()))
    })
}

fn parse_edition_name(words: &[&str]) -> Option<String> {
    let lowered = words
        .iter()
        .map(|word| word.to_ascii_lowercase())
        .collect::<Vec<_>>();
    if lowered
        .windows(2)
        .any(|window| matches!(window, [first, second] if (first == "director" || first == "directors" || first == "director's") && *second == "cut"))
    {
        return Some("Director's Cut".to_owned());
    }
    if lowered
        .windows(2)
        .any(|window| matches!(window, [first, second] if *first == "extended" && (*second == "cut" || *second == "edition")))
    {
        return Some("Extended Cut".to_owned());
    }
    if lowered
        .windows(2)
        .any(|window| matches!(window, [first, second] if *first == "final" && (*second == "cut" || *second == "edition")))
    {
        return Some("Final Cut".to_owned());
    }
    if lowered.windows(2).any(
        |window| matches!(window, [first, second] if *first == "special" && *second == "edition"),
    ) {
        return Some("Special Edition".to_owned());
    }
    if lowered.windows(2).any(
        |window| matches!(window, [first, second] if *first == "ultimate" && *second == "edition"),
    ) {
        return Some("Ultimate Edition".to_owned());
    }
    if lowered.windows(2).any(
        |window| matches!(window, [first, second] if *first == "theatrical" && *second == "cut"),
    ) {
        return Some("Theatrical Cut".to_owned());
    }
    [("unrated", "Unrated"), ("remastered", "Remastered")]
        .iter()
        .find_map(|(token, label)| {
            lowered
                .iter()
                .any(|word| word == token)
                .then_some((*label).to_owned())
        })
}

fn parse_quality_label(words: &[&str]) -> Option<String> {
    let resolution = words
        .iter()
        .find_map(|word| match word.to_ascii_lowercase().as_str() {
            "4k" | "uhd" => Some("4K".to_owned()),
            "2160p" | "1080p" | "720p" | "576p" | "480p" => Some(word.to_ascii_lowercase()),
            _ => None,
        });
    let dynamic_range = words
        .iter()
        .find_map(|word| match word.to_ascii_lowercase().as_str() {
            "hdr" | "hdr10" | "hdr10+" => Some("HDR"),
            "sdr" => Some("SDR"),
            _ => None,
        });
    match (resolution, dynamic_range) {
        (Some(resolution), Some(dynamic_range)) => Some(format!("{resolution} {dynamic_range}")),
        (Some(resolution), None) => Some(resolution),
        (None, Some(dynamic_range)) => Some(dynamic_range.to_owned()),
        (None, None) => None,
    }
}

fn strip_trailing_season_number(value: &str) -> Option<String> {
    let mut words = value.split_whitespace().collect::<Vec<_>>();
    let last = words.last().copied()?;
    if last.chars().all(|character| character.is_ascii_digit())
        && words.len() > 1
        && words[..words.len() - 1]
            .iter()
            .any(|word| word.chars().any(is_cjk))
    {
        words.pop();
        return Some(words.join(" "));
    }
    None
}

fn is_cjk(character: char) -> bool {
    matches!(
        character as u32,
        0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xf900..=0xfaff
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preserves_pure_year_and_leading_year_titles() {
        assert_eq!(title_candidates("1917"), vec!["1917"]);
        assert_eq!(title_candidates("2012"), vec!["2012"]);
        let parsed = parse_media_name("1917.2019.1080p.BluRay.mkv", MediaKind::Movie).unwrap();
        assert_eq!(parsed.title, "1917");
        assert_eq!(parsed.production_year, Some(2019));

        let odyssey =
            parse_media_name("2001 A Space Odyssey (1968).mkv", MediaKind::Movie).unwrap();
        assert_eq!(odyssey.title, "2001 A Space Odyssey");
        assert_eq!(odyssey.production_year, Some(1968));
    }

    #[test]
    fn does_not_truncate_dotted_titles_that_are_not_media_extensions() {
        let parsed = parse_media_name("Dr. Strangelove", MediaKind::Movie).unwrap();
        assert_eq!(parsed.title, "Dr Strangelove");

        let robot = parse_media_name("Mr. Robot", MediaKind::Series).unwrap();
        assert_eq!(robot.title, "Mr Robot");
    }

    #[test]
    fn preserves_common_english_words_like_final_and_special_in_titles() {
        let parsed = parse_media_name("Final Destination (2000)", MediaKind::Movie).unwrap();
        assert_eq!(parsed.title, "Final Destination");
        assert_eq!(parsed.production_year, Some(2000));
        assert_eq!(parsed.edition_name, None);

        let ff = parse_media_name("Final Fantasy VII", MediaKind::Movie).unwrap();
        assert_eq!(ff.title, "Final Fantasy VII");

        let dc = parse_media_name("Blade Runner (1982) Final Cut.mkv", MediaKind::Movie).unwrap();
        assert_eq!(dc.title, "Blade Runner (Final Cut)");
        assert_eq!(dc.edition_name.as_deref(), Some("Final Cut"));
    }

    #[test]
    fn handles_chinese_numeral_seasons_without_corrupting_normal_titles() {
        assert_eq!(clean_title("老友记 第一季"), "老友记");
        assert_eq!(clean_title("庆余年 第二季"), "庆余年");
        assert_eq!(clean_title("第一滴血"), "第一滴血");
        assert_eq!(clean_title("四季"), "四季");
        let parsed = parse_media_name("庆余年 第二季 第十二集.mkv", MediaKind::Episode).unwrap();
        assert_eq!(parsed.title, "庆余年");
        assert_eq!(parsed.season, Some(2));
        assert_eq!(parsed.episode, Some(12));
    }

    #[test]
    fn strips_provider_id_tags_and_web_dl_pairs() {
        assert_eq!(
            clean_title("Dune (2021) [tmdbid=438631] 2160p WEB-DL H.265.mkv"),
            "Dune"
        );
    }
}
