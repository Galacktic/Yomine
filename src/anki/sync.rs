//! Keeps Yomine's copy of the open Anki collection (`db::anki`) in step with Anki.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
        HashSet,
    },
    sync::Mutex,
    time::Instant,
};

use rayon::iter::{
    IntoParallelIterator,
    ParallelIterator,
};
use regex::Regex;
use wana_kana::IsJapaneseStr;

use super::{
    client::{
        deck_search_query,
        AnkiError,
        NoteInfo,
    },
    types::{
        FieldMapping,
        Vocab,
    },
};
use crate::{
    core::utils::{
        FilterKana,
        NormalizeLongVowel,
    },
    persistence::db,
};

static RUNNING: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Reads the notes added or edited in the open collection since the last sync, and marks
/// deleted ones gone, including notes Yomine recorded creating. Returns whether the copy
/// changed. One sync runs at a time.
pub async fn sync(
    model_mapping: &HashMap<String, FieldMapping>,
    decks: &[String],
) -> Result<bool, AnkiError> {
    let _running = RUNNING.lock().await;
    harvest(model_mapping, decks).await.inspect_err(|_| anki_unreachable())
}

/// Reads the notes Anki announced changing and marks the ones it announced deleted gone,
/// including notes Yomine recorded creating. Runs a full `sync` instead when the copy
/// isn't current for the collection and mapping.
pub async fn sync_changed(
    model_mapping: &HashMap<String, FieldMapping>,
    decks: &[String],
    changed: &[u64],
    deleted: &[u64],
) -> Result<bool, AnkiError> {
    let _running = RUNNING.lock().await;
    let mapping = mapping_key(model_mapping, decks);
    let stored = db::with(|conn| {
        let collection = db::anki::active_collection(conn)?;
        Ok((db::anki::harvest_state(conn, &collection)?, collection))
    })
    .inspect_err(|e| eprintln!("{e}"))
    .ok()
    .filter(|(state, collection)| {
        CURRENT.lock().unwrap_or_else(|e| e.into_inner()).contains(collection)
            && state.mapping.as_deref() == Some(mapping.as_str())
    });
    let Some((stored, collection)) = stored else {
        return harvest(model_mapping, decks).await.inspect_err(|_| anki_unreachable());
    };

    let anki = super::current();
    let deleted: HashSet<u64> = deleted.iter().copied().collect();
    let mut fetch: Vec<u64> = changed
        .iter()
        .copied()
        .filter(|id| !deleted.contains(id))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    if !fetch.is_empty() && !decks.is_empty() {
        let deck_filter = deck_search_query(decks);
        let mut filtered = Vec::new();
        for chunk in fetch.chunks(500) {
            let nids = chunk.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
            filtered.extend(anki.find_notes(&format!("{deck_filter} nid:{nids}")).await?);
        }
        fetch = filtered;
    }
    let (cards, sentences) = fetch_vocab(&anki, &fetch, model_mapping).await?;
    let mut present = stored.notes;
    present.extend(&fetch);
    present.retain(|id| !deleted.contains(id));
    let note_ids: Vec<u64> = present.into_iter().collect();
    let now = db::now_ms();
    let harvest = db::anki::Harvest {
        note_ids: &note_ids,
        fetched: &fetch,
        cards: &cards,
        sentences: &sentences,
        full: false,
        mapping: &mapping,
    };
    let deleted: Vec<u64> = deleted.into_iter().collect();
    println!(
        "Synced {} changed and {} deleted notes from Anki profile {collection:?}",
        fetch.len(),
        deleted.len()
    );
    db::with(|conn| {
        db::anki::apply_harvest(conn, &collection, &harvest, now)?;
        db::notes::mark_deleted(conn, &deleted, now)
    })
    .map_err(|e| eprintln!("Failed to save Anki vocab cache: {e}"))
    .ok();
    Ok(!fetch.is_empty() || !deleted.is_empty())
}

fn mapping_key(model_mapping: &HashMap<String, FieldMapping>, decks: &[String]) -> String {
    const SYNC_VERSION: u8 = 2;
    let deck_set: BTreeSet<&str> =
        decks.iter().map(|d| d.trim()).filter(|d| !d.is_empty()).collect();
    serde_json::to_string(&(
        SYNC_VERSION,
        model_mapping.iter().collect::<BTreeMap<_, _>>(),
        deck_set,
    ))
    .expect("field mappings are plain data")
}

/// Collections harvested in full since Yomine started or Anki last stopped answering.
/// Their next harvests fetch only new and edited notes; intervals refresh with a full one.
static CURRENT: Mutex<Vec<String>> = Mutex::new(Vec::new());

/// Anki stopped answering, so anything may have changed: the next harvests are full.
pub(crate) fn anki_unreachable() {
    CURRENT.lock().unwrap_or_else(|e| e.into_inner()).clear();
}

async fn harvest(
    model_mapping: &HashMap<String, FieldMapping>,
    decks: &[String],
) -> Result<bool, AnkiError> {
    let start = Instant::now();
    let anki = super::current();
    let collection = anki.profile().await?;
    let mapping = mapping_key(model_mapping, decks);
    let note_ids = anki.find_notes(&deck_search_query(decks)).await?;
    let now = db::now_ms();

    let current = CURRENT.lock().unwrap_or_else(|e| e.into_inner()).contains(&collection);
    let stored = db::with(|conn| db::anki::harvest_state(conn, &collection))
        .inspect_err(|e| eprintln!("{e}"))
        .ok()
        .filter(|s| {
            current && s.mapping.as_deref() == Some(mapping.as_str()) && !s.notes.is_empty()
        });
    let fetch: Vec<u64> = match (&stored, stored.as_ref().and_then(|s| s.harvested_at)) {
        (Some(stored), Some(harvested_at)) => {
            let edited: HashSet<u64> =
                anki.edited_since(harvested_at, now).await?.into_iter().collect();
            note_ids
                .iter()
                .copied()
                .filter(|id| !stored.notes.contains(id) || edited.contains(id))
                .collect()
        }
        _ => note_ids.clone(),
    };
    let full = fetch.len() == note_ids.len();

    let (cards, sentences) = fetch_vocab(&anki, &fetch, model_mapping).await?;
    println!(
        "Harvested {} of {} notes from Anki profile {collection:?} ({:.1}s)",
        fetch.len(),
        note_ids.len(),
        start.elapsed().as_secs_f32()
    );

    let present: HashSet<u64> = note_ids.iter().copied().collect();
    let removed = stored.as_ref().is_some_and(|s| s.notes.iter().any(|id| !present.contains(id)));
    let recorded_gone = mark_recorded_gone(&collection, &present, now);

    if full && cards.is_empty() {
        eprintln!("Anki returned no vocab; keeping the existing cache");
        return Ok(recorded_gone);
    }
    let harvest = db::anki::Harvest {
        note_ids: &note_ids,
        fetched: &fetch,
        cards: &cards,
        sentences: &sentences,
        full,
        mapping: &mapping,
    };
    match db::with(|conn| db::anki::apply_harvest(conn, &collection, &harvest, now)) {
        Ok(()) if full => CURRENT.lock().unwrap_or_else(|e| e.into_inner()).push(collection),
        Ok(()) => {}
        Err(e) => {
            eprintln!("Failed to save Anki vocab cache: {e}");
            return Ok(recorded_gone);
        }
    }
    Ok(!fetch.is_empty() || removed || recorded_gone)
}

/// The vocab cards and sentences of `ids`, with each card's latest interval.
async fn fetch_vocab(
    anki: &super::Anki,
    ids: &[u64],
    model_mapping: &HashMap<String, FieldMapping>,
) -> Result<(Vec<(u64, Vocab)>, Vec<super::mined::MinedSentence>), AnkiError> {
    let (mut cards, sentences) =
        read_notes(model_mapping, anki.vocab_notes(ids, model_mapping).await?);
    let card_ids: Vec<u64> = cards.iter().filter_map(|(_, card)| card.card_id).collect();
    let intervals: HashMap<u64, i32> =
        card_ids.iter().copied().zip(anki.intervals(&card_ids).await?).collect();
    for (_, card) in &mut cards {
        // Negative intervals are in seconds (learning/relearning), positive in days.
        card.interval = card.card_id.and_then(|id| intervals.get(&id)).map(|&interval| {
            if interval >= 0 {
                interval as f32
            } else {
                interval.unsigned_abs() as f32 / 86400.0
            }
        });
    }
    Ok((cards, sentences))
}

/// Marks the notes Yomine created in `collection` deleted when Anki no longer has them.
fn mark_recorded_gone(collection: &str, present: &HashSet<u64>, now: i64) -> bool {
    let result = db::with(|conn| {
        let gone: Vec<u64> = db::notes::live_ids(conn, collection)?
            .into_iter()
            .filter(|id| !present.contains(id))
            .collect();
        db::notes::mark_deleted(conn, &gone, now)?;
        Ok(!gone.is_empty())
    });
    result.unwrap_or_else(|e| {
        eprintln!("Failed to mark deleted notes: {e}");
        false
    })
}

/// Infer fallback mappings for any unmapped note types seen in `notes` so cards
/// in mixed-model decks (e.g. Core 2k/6k `Japanese-75658`, `JpMonoNote`, mobile variants)
/// are still indexed even when only the mining note type is manually configured.
fn effective_model_mappings(
    configured: &HashMap<String, FieldMapping>,
    notes: &[NoteInfo],
) -> HashMap<String, FieldMapping> {
    let mut mappings = configured.clone();
    let mut samples: HashMap<String, (bool, &NoteInfo)> = HashMap::new();
    for note in notes {
        if mappings.contains_key(&note.note_type) || note.fields.is_empty() {
            continue;
        }
        let has_kanji = note.fields.values().any(|v| clean_anki_term(v).chars().any(crate::core::utils::is_kanji_char));
        let replace = match samples.get(&note.note_type) {
            None => true,
            Some((prev_kanji, _)) => !*prev_kanji && has_kanji,
        };
        if replace {
            samples.insert(note.note_type.clone(), (has_kanji, note));
        }
    }
    let empty_templates = HashMap::new();
    for (note_type, (_, sample)) in samples {
        let mut field_order = sample.field_order.clone();
        if field_order.is_empty() {
            field_order = sample.fields.keys().cloned().collect();
            field_order.sort();
        }
        let cleaned_fields: HashMap<String, String> = sample
            .fields
            .iter()
            .map(|(k, v)| (k.clone(), clean_anki_term(v)))
            .collect();
        let guess = super::field_guessing::guess_mapping(
            &note_type,
            &field_order,
            Some(&cleaned_fields),
            &empty_templates,
        );
        if let Some(term_field) = guess.term {
            mappings.insert(
                note_type,
                FieldMapping {
                    term_field,
                    reading_field: guess.reading.unwrap_or_default(),
                    sentence_field: guess.sentence,
                    sentence_audio_field: None,
                    picture_field: None,
                    source_field: None,
                },
            );
        }
    }
    mappings
}

/// Vocab cards, by note id, and sentence-field values (issue #3) of the given notes.
fn read_notes(
    model_mapping: &HashMap<String, FieldMapping>,
    notes: Vec<NoteInfo>,
) -> (Vec<(u64, Vocab)>, Vec<super::mined::MinedSentence>) {
    let effective = effective_model_mappings(model_mapping, &notes);
    let sentences = notes
        .iter()
        .filter_map(|note| {
            let mapping = effective.get(&note.note_type)?;
            let sentence_field = mapping.sentence_field.as_ref()?;
            let value = note.fields.get(sentence_field)?;
            let normalized = super::mined::normalize_sentence(value);
            (!normalized.is_empty())
                .then_some(super::mined::MinedSentence { note_id: note.id, sentence: normalized })
        })
        .collect();

    let cards = notes
        .into_par_iter()
        .filter_map(|note| {
            let field_mapping = effective.get(&note.note_type)?;
            let raw_term = note.fields.get(&field_mapping.term_field)?;
            let raw_reading = note
                .fields
                .get(&field_mapping.reading_field)
                .map(String::as_str)
                .unwrap_or_default();
            let term = clean_anki_term(raw_term);
            if term.is_empty() {
                return None;
            }
            let reading = clean_anki_reading(raw_reading, raw_term, &term);
            Some((
                note.id,
                Vocab {
                    term,
                    reading,
                    card_id: note.cards.first().copied(),
                    interval: None,
                },
            ))
        })
        .collect();
    (cards, sentences)
}

fn strip_ruby_annotations(raw: &str) -> String {
    static RUBY_RT: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"(?is)<r[tp][^>]*>.*?</r[tp]>").unwrap());
    RUBY_RT.replace_all(raw, "").into_owned()
}

fn strip_bracket_furigana(raw: &str) -> String {
    static BRACKET: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\[[^\]]*\]").unwrap());
    BRACKET.replace_all(raw, "").into_owned()
}

fn clean_anki_term(raw: &str) -> String {
    let without_ruby = strip_ruby_annotations(raw);
    let without_html = super::mined::strip_html(&without_ruby);
    let without_brackets = strip_bracket_furigana(&without_html);
    without_brackets
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn clean_anki_reading(raw_reading: &str, raw_term: &str, cleaned_term: &str) -> String {
    static SOUND: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"\[sound:[^\]]*\]").unwrap());
    let cleaned = super::mined::strip_html(&SOUND.replace_all(raw_reading, ""));
    let kana = cleaned.filter_kana().normalize_long_vowel().into_owned();
    if !kana.is_empty() {
        return kana;
    }
    if cleaned_term.is_kana() {
        return cleaned_term.to_string();
    }
    // Extract reading from furigana markup when the reading field itself is blank.
    if raw_term.contains('[') || raw_term.contains("<rt") || raw_term.contains("<RT") {
        let expanded = expand_furigana_reading(raw_term);
        let inferred = expanded.filter_kana().normalize_long_vowel().into_owned();
        if !inferred.is_empty() {
            return inferred;
        }
    }
    String::new()
}

/// Converts `一[ひと]つ` or `<ruby>食<rt>た</rt></ruby>べる` into its kana reading (`ひとつ`, `たべる`).
fn expand_furigana_reading(raw: &str) -> String {
    static RUBY_BASE: std::sync::LazyLock<Regex> = std::sync::LazyLock::new(|| {
        Regex::new(r"(?is)<ruby[^>]*>(.*?)<rt[^>]*>(.*?)</rt>.*?</ruby>").unwrap()
    });
    static KANJI_BRACKET: std::sync::LazyLock<Regex> =
        std::sync::LazyLock::new(|| Regex::new(r"[\p{Han}々]+\[([^\]]+)\]").unwrap());
    let ruby_expanded = RUBY_BASE.replace_all(raw, "$2");
    let without_html = super::mined::strip_html(&ruby_expanded);
    let bracket_expanded = KANJI_BRACKET.replace_all(&without_html, "$1");
    bracket_expanded.into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_notes_cleans_html_ruby_and_bracket_furigana() {
        let mapping = HashMap::from([(
            "Core".to_string(),
            FieldMapping {
                term_field: "Term".into(),
                reading_field: "Reading".into(),
                sentence_field: None,
                sentence_audio_field: None,
                picture_field: None,
                source_field: None,
            },
        )]);
        let notes = vec![
            NoteInfo {
                id: 1,
                note_type: "Core".into(),
                fields: HashMap::from([
                    ("Term".into(), "<b>一[ひと]つ</b>".into()),
                    ("Reading".into(), String::new()),
                ]),
                field_order: vec!["Term".into(), "Reading".into()],
                cards: vec![10],
            },
            NoteInfo {
                id: 2,
                note_type: "Core".into(),
                fields: HashMap::from([
                    ("Term".into(), "<ruby>食<rt>た</rt></ruby>べる".into()),
                    ("Reading".into(), "<span>たべる</span>[sound:a.mp3]".into()),
                ]),
                field_order: vec!["Term".into(), "Reading".into()],
                cards: vec![20],
            },
        ];
        let (cards, _) = read_notes(&mapping, notes);
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0].1.term, "一つ");
        assert_eq!(cards[0].1.reading, "ひとつ");
        assert_eq!(cards[1].1.term, "食べる");
        assert_eq!(cards[1].1.reading, "たべる");
    }

    #[test]
    fn read_notes_infers_unmapped_note_types_preserving_field_order() {
        let configured = HashMap::new();
        let notes = vec![
            NoteInfo {
                id: 1,
                note_type: "Japanese-75658".into(),
                fields: HashMap::from([
                    ("Vocabulary-Kanji".into(), "一つ".into()),
                    ("Vocabulary-Furigana".into(), "一[ひと]つ".into()),
                    ("Vocabulary-Kana".into(), "ひとつ".into()),
                    ("Expression".into(), "<b>一つ</b>ください。".into()),
                ]),
                field_order: vec![
                    "Vocabulary-Kanji".into(),
                    "Vocabulary-Furigana".into(),
                    "Vocabulary-Kana".into(),
                    "Expression".into(),
                ],
                cards: vec![100],
            },
            NoteInfo {
                id: 2,
                note_type: "JpMonoNote".into(),
                fields: HashMap::from([
                    ("expression".into(), "猫".into()),
                    ("reading".into(), "ねこ".into()),
                ]),
                field_order: vec!["expression".into(), "reading".into()],
                cards: vec![200],
            },
        ];
        let (cards, _) = read_notes(&configured, notes);
        assert_eq!(cards.len(), 2);
        assert_eq!(cards[0].1.term, "一つ");
        assert_eq!(cards[0].1.reading, "ひとつ");
        assert_eq!(cards[1].1.term, "猫");
        assert_eq!(cards[1].1.reading, "ねこ");
    }

    #[test]
    fn mapping_key_changes_when_selected_decks_change() {
        let mapping = HashMap::new();
        assert_ne!(
            mapping_key(&mapping, &["Deck A".into()]),
            mapping_key(&mapping, &["Deck B".into()])
        );
        assert_eq!(
            mapping_key(&mapping, &["Deck B".into(), "Deck A".into()]),
            mapping_key(&mapping, &["Deck A".into(), "Deck B".into()])
        );
    }
}
