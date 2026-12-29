use std::collections::BTreeSet;

/// Translates Japanese/English JAV genres into Simplified Chinese when `zh_cn` is requested,
/// strips promotional/noise tags, and deduplicates while preserving order.
pub fn normalize_genres(raw_genres: &[String], zh_cn: bool) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for raw in raw_genres {
        let trimmed = raw.trim();
        if trimmed.is_empty() || is_junk_tag(trimmed) {
            continue;
        }
        let mapped = if zh_cn {
            translate_genre_to_zh(trimmed).unwrap_or(trimmed)
        } else {
            trimmed
        };
        let key = mapped.to_ascii_lowercase();
        if seen.insert(key) {
            out.push(mapped.to_owned());
        }
    }
    out
}

/// Normalizes actress names by stripping parenthetical aliases and collapsing whitespace.
pub fn normalize_actor_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let without_paren = trimmed.split(['(', '（']).next().unwrap_or(trimmed).trim();
    without_paren
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_junk_tag(tag: &str) -> bool {
    let lower = tag.to_ascii_lowercase();
    matches!(
        tag,
        "ハイビジョン"
            | "独占配信"
            | "配信専用"
            | "サンプル動画"
            | "割引"
            | "セール"
            | "期間限定"
            | "4時間以上作品"
            | "ベスト・総集編"
    ) || matches!(
        lower.as_str(),
        "hd" | "fhd" | "uhd" | "4k" | "1080p" | "high definition" | "exclusive" | "sample"
    )
}

fn translate_genre_to_zh(tag: &str) -> Option<&'static str> {
    Some(match tag {
        // Common DMM / MGStage / JavBus Japanese tags
        "単体作品" | "单体作品" => "单体作品",
        "巨乳" => "巨乳",
        "爆乳" => "爆乳",
        "美乳" => "美乳",
        "美少女" => "美少女",
        "美脚" | "美腿" => "美腿",
        "美尻" => "美臀",
        "スレンダー" => "苗条",
        "高身長" => "高挑",
        "ミニ系" | "小柄" => "娇小",
        "人妻" | "人妻・主婦" => "人妻",
        "熟女" => "熟女",
        "お姉さん" => "御姐",
        "ギャル" => "辣妹",
        "女子大生" => "大学生",
        "OL" => "职场OL",
        "ナース" | "看護婦" => "护士",
        "女教師" => "女教师",
        "メイド" => "女仆",
        "コスプレ" => "角色扮演",
        "制服" => "制服",
        "水着" => "泳装",
        "ランジェリー" | "下着" => "内衣",
        "パンスト・タイツ" | "パンスト" => "丝袜",
        "ニーソックス" => "过膝袜",
        "眼鏡" | "メガネ" => "眼镜",
        "ショートカット" => "短发",
        "黒髪" => "黑发",
        "中出し" => "中出",
        "顔射" => "颜射",
        "潮吹き" => "潮吹",
        "パイズリ" => "乳交",
        "フェラ" => "口交",
        "手コキ" => "手交",
        "騎乗位" => "骑乘位",
        "バック" => "后入",
        "正常位" => "正常位",
        "3P・4P" | "3P" => "多人运动",
        "乱交" => "群交",
        "レズ" => "女同",
        "ドラマ" => "剧情",
        "主観" => "主观视角",
        "ドキュメンタリー" => "纪录片",
        "デビュー作品" => "出道作品",
        "引退作品" => "引退作品",
        "素人" => "素人",
        "ナンパ" => "搭讪",
        "企画" => "企划",
        "温泉" => "温泉",
        "ホテル" => "酒店",
        "エステ" | "マッサージ" => "按摩",
        "寝取り・寝取られ・NTR" | "NTR" => "NTR",
        "不倫" => "出轨",
        "痴女" => "痴女",
        "拘束" => "拘束",
        "調教" => "调教",
        "イラマチオ" => "深喉",
        "キス・接吻" => "接吻",
        "汗だく" => "汗流浃背",
        "オイル" => "精油",
        "ローション" => "润滑液",
        "おもちゃ" | "電マ" | "バイブ" => "情趣玩具",
        "オナニー" => "自慰",
        "VR専用" | "VR" => "VR",
        "8KVR" => "8K VR",
        "無修正" | "无码" => "无码",
        "流出" => "流出",
        "色白" => "白皙",
        "日焼け" => "小麦色",
        "クビレ" => "纤腰",
        "巨尻" => "丰臀",
        "アイドル・芸能人" => "偶像艺人",
        "モデル" => "模特",
        "アスリート" => "运动系",
        "キャビンアテンダント" => "空姐",
        "秘書" => "秘书",
        "家庭教師" => "家教",
        "ウェイトレス" => "服务生",
        "バニーガール" => "兔女郎",
        "チャイナドレス" => "旗袍",
        "浴衣" | "着物・喪服" => "和服浴衣",
        // Common English TPDB/StashDB tags
        "Big Tits" | "Big Boobs" => "巨乳",
        "Slim" | "Petite" => "苗条",
        "Cosplay" => "角色扮演",
        "Lingerie" => "内衣",
        "Stockings" => "丝袜",
        "Creampie" => "中出",
        "Blowjob" => "口交",
        "POV" => "主观视角",
        "Threesome" => "多人运动",
        "MILF" => "熟女",
        "Amateur" => "素人",
        "Uncensored" => "无码",
        "Solo" => "单体作品",
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_japanese_genres_and_strips_junk() {
        let input = vec![
            "単体作品".to_owned(),
            "ハイビジョン".to_owned(),
            "巨乳".to_owned(),
            "Big Tits".to_owned(),
            "独占配信".to_owned(),
            "ドラマ".to_owned(),
        ];
        let zh = normalize_genres(&input, true);
        assert_eq!(zh, vec!["单体作品", "巨乳", "剧情"]);

        let orig = normalize_genres(&input, false);
        assert_eq!(orig, vec!["単体作品", "巨乳", "Big Tits", "ドラマ"]);
    }

    #[test]
    fn normalizes_actor_aliases() {
        assert_eq!(normalize_actor_name("三上悠亜（鬼頭桃菜）"), "三上悠亜");
        assert_eq!(
            normalize_actor_name("  Yua   Mikami (alias) "),
            "Yua Mikami"
        );
    }
}
