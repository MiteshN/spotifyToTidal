//! Text folding and similarity: turns the many ways services write a name into one comparable form.

use any_ascii::any_ascii;
use unicode_normalization::UnicodeNormalization;

/// Lowercase words separated by single spaces, without accents or punctuation.
///
/// Letters of every script are kept, so Japanese or Cyrillic names never fold to nothing. A `*` inside
/// a word is kept as a wildcard ("F**k"). A name made only of symbols ("+", "???") is returned as is.
pub fn fold(text: &str) -> String {
    let nfkc: String = text.nfkc().collect::<String>().to_lowercase();
    let mut words: Vec<String> = Vec::new();
    for raw in nfkc.split_whitespace() {
        let raw = join_initials(raw);
        let chars: Vec<char> = raw.nfd().filter(|c| !('\u{0300}'..='\u{036f}').contains(c)).collect();
        // Recompose, so Japanese voiced kana and Hangul stay single letters.
        let chars: Vec<char> = chars.into_iter().nfc().collect();
        let mut word = String::new();
        for (i, &c) in chars.iter().enumerate() {
            let prev = i.checked_sub(1).map(|p| chars[p]);
            let next = chars.get(i + 1).copied();
            let letter = |c: Option<char>| c.is_some_and(char::is_alphanumeric);
            match c {
                '\'' | '’' | '‘' | '`' | '´' | 'ʼ' | '"' | '“' | '”' => {}
                '$' if letter(prev) || letter(next) => word.push('s'),
                '!' if letter(prev) && letter(next) => word.push('i'),
                '*' if letter(prev) || prev == Some('*') => word.push('*'),
                '&' | '+' if !letter(prev) && !letter(next) && chars.len() == 1 => word.push_str("and"),
                'ı' => word.push('i'),
                'ø' => word.push('o'),
                'ł' => word.push('l'),
                'đ' | 'ð' => word.push('d'),
                'ß' => word.push_str("ss"),
                'æ' => word.push_str("ae"),
                'œ' => word.push_str("oe"),
                'þ' => word.push_str("th"),
                c if c.is_alphanumeric() || is_mark(c) => word.push(c),
                _ => push_word(&mut words, &mut word),
            }
        }
        push_word(&mut words, &mut word);
    }
    if words.is_empty() {
        return nfkc.split_whitespace().collect::<Vec<_>>().join(" ");
    }
    words.join(" ")
}

fn push_word(words: &mut Vec<String>, word: &mut String) {
    let w = word.trim_end_matches('*');
    if !w.is_empty() {
        // Keep the stars of a censored ending ("f***"), but not of a footnote ("song*").
        let stars = word.len() - w.len();
        words.push(if stars >= 2 { word.clone() } else { w.to_string() });
    }
    word.clear();
}

/// Combining signs that belong to a letter in Indic, Thai, Arabic and Hebrew writing.
fn is_mark(c: char) -> bool {
    matches!(c as u32, 0x0591..=0x05C7 | 0x0610..=0x061A | 0x064B..=0x065F | 0x0900..=0x0DFF | 0x0E00..=0x0EFF | 0x0F00..=0x109F | 0x1780..=0x17FF | 0x3099..=0x309A | 0x30FC)
}

/// "r.e.m." and "u.s.a" are one word each.
fn join_initials(word: &str) -> String {
    let body = word.trim_matches(|c: char| !c.is_alphanumeric() && c != '.');
    let parts: Vec<&str> = body.split('.').filter(|p| !p.is_empty()).collect();
    if parts.len() >= 2
        && body.contains('.')
        && parts.iter().all(|p| p.chars().count() == 1 && p.chars().all(char::is_alphabetic))
    {
        word.replace('.', "")
    } else {
        word.to_string()
    }
}

/// Whether the text has letters outside the Latin alphabet.
pub fn has_other_script(text: &str) -> bool {
    text.nfkc().any(|c| c.is_alphabetic() && !matches!(c as u32, 0x41..=0x24F | 0x1E00..=0x1EFF))
}

/// Hebrew and Arabic leave vowels out, so their romanized forms only compare by consonants.
fn is_consonant_script(text: &str) -> bool {
    text.chars().any(|c| matches!(c as u32, 0x0590..=0x06FF | 0x0750..=0x077F))
}

/// The text in Latin letters, folded.
pub fn romanize(text: &str) -> String {
    fold(&any_ascii(&text.nfkc().collect::<String>()))
}

fn consonants(text: &str) -> String {
    text.chars().filter(|c| c.is_ascii_alphanumeric() && !"aeiouwy".contains(*c)).collect()
}

/// How alike two folded strings are, 0 to 1. Extra words cost; order and spacing do not.
pub fn similarity(a: &str, b: &str) -> f64 {
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    if a == b {
        return 1.0;
    }
    let (ca, cb) = (a.replace(' ', ""), b.replace(' ', ""));
    if ca == cb {
        return 1.0;
    }
    let sorted = |s: &str| {
        let mut w: Vec<&str> = s.split(' ').collect();
        w.sort_unstable();
        w.join(" ")
    };
    ratio(&ca, &cb).max(ratio(a, b)).max(ratio(&sorted(a), &sorted(b)))
}

/// Similarity of two names as written, reading them in Latin letters when their scripts differ.
/// The flag says whether the answer rests on romanization and so deserves a second look.
pub fn similarity_across_scripts(a: &str, b: &str) -> (f64, bool) {
    let direct = similarity(&fold(a), &fold(b));
    let (fa, fb) = (has_other_script(a), has_other_script(b));
    if direct >= 1.0 || !(fa || fb) {
        return (direct, false);
    }
    let (ra, rb) = (romanize(a), romanize(b));
    let mut read = if ra.len().min(rb.len()) >= 3 || fa == fb { similarity(&ra, &rb) } else { 0.0 };
    if is_consonant_script(a) != is_consonant_script(b) {
        let (ka, kb) = (consonants(&ra), consonants(&rb));
        if ka.len() >= 3 && ka == kb {
            read = read.max(0.95);
        }
    }
    // Two spellings in the same script (traditional and simplified Chinese) need no second look.
    if read > direct { (read, fa != fb) } else { (direct, false) }
}

/// 1 minus the edit distance over the longer length. `*` stands for any letter.
fn ratio(a: &str, b: &str) -> f64 {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut cur = vec![0; b.len() + 1];
    for (i, &ca) in a.iter().enumerate() {
        cur[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let cost = usize::from(!(ca == cb || ca == '*' || cb == '*'));
            cur[j + 1] = (prev[j + 1] + 1).min(cur[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    1.0 - prev[b.len()] as f64 / a.len().max(b.len()) as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn folds_the_ways_services_write_a_name() {
        for (text, want) in [
            ("Don’t Stop Me Now", "dont stop me now"),
            ("Beyoncé", "beyonce"),
            ("R.E.M.", "rem"),
            ("A$AP Rocky", "asap rocky"),
            ("Ke$ha", "kesha"),
            ("P!nk", "pink"),
            ("AC/DC", "ac dc"),
            ("Simon & Garfunkel", "simon and garfunkel"),
            ("Ｆｕｌｌ Ｗｉｄｔｈ", "full width"),
            ("MØ", "mo"),
            ("Canlı", "canli"),
            ("???", "???"),
            ("ガラス", "ガラス"),
            ("Кино", "кино"),
        ] {
            assert_eq!(fold(text), want, "{text}");
        }
    }

    #[test]
    fn voiced_kana_stay_distinct() {
        assert_ne!(fold("ガラス"), fold("カラス"));
    }

    #[test]
    fn stars_match_any_letter() {
        assert_eq!(similarity(&fold("F**k You"), &fold("Fuck You")), 1.0);
        assert_eq!(similarity(&fold("Sh*t"), &fold("Shit")), 1.0);
        assert!(similarity(&fold("F**k You"), &fold("Thank You")) < 0.8);
    }

    #[test]
    fn reads_across_scripts() {
        assert!(similarity_across_scripts("Группа крови", "Gruppa krovi").0 > 0.9);
        assert!(similarity_across_scripts("Группа крови", "Gruppa krovi").1);
        assert_eq!(similarity_across_scripts("說好不哭", "说好不哭"), (1.0, false));
        assert!(similarity_across_scripts("Кино", "Ария").0 < 0.5);
    }
}
