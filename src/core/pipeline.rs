use std::{
    collections::HashSet,
    sync::Arc,
    time::Instant,
};

use wana_kana::ConvertJapanese;

use super::YomineError;

#[derive(Debug, Clone)]
pub struct FilterResult {
    pub terms: Vec<Term>,           // Unknown terms for mining table
    pub anki_filtered: Vec<Term>,   // Terms matched and known by Anki
    pub ignore_filtered: Vec<Term>, // Terms filtered by ignore list
}

/// Selects where the Anki "known terms" knowledge comes from when filtering.
pub enum AnkiFilter {
    /// Score against a vocab snapshot; `None` leaves every term unknown.
    Snapshot(Option<Arc<AnkiState>>),
    /// Partition by an explicit set of known lemma forms (ignore-list refresh).
    KnownLemmas(HashSet<String>),
}
use crate::{
    anki::{
        comprehensibility::calculate_sentence_comprehension,
        AnkiState,
    },
    core::{
        text_filter::{
            apply_to_text,
            CompiledFilter,
        },
        LanguageTools,
        Sentence,
        SourceFile,
        Term,
    },
    parser,
    segmentation::tokenizer::extract_words_with,
};

pub async fn process_source_file(
    source_file: &SourceFile,
    language_tools: &LanguageTools,
    text_filters: &[CompiledFilter],
    anki_state: Option<Arc<AnkiState>>,
) -> Result<(Vec<Term>, FilterResult, Vec<Sentence>, f32), YomineError> {
    // Parse the source file
    let sentences =
        parser::read(source_file).map_err(|e| YomineError::FailedToLoadFile(e.to_string()))?;
    println!("Parsed {} sentences", sentences.len());

    process_sentences(sentences, language_tools, text_filters, anki_state).await
}

/// The shared tail of file processing: tokenize/segment `sentences`, dedupe
/// terms, apply the ignore + cached-Anki filters, and compute comprehension.
/// Split from `process_source_file` so non-file sources (the asbplayer subtitle
/// importer, issue #105) run the identical pipeline.
pub async fn process_sentences(
    mut sentences: Vec<Sentence>,
    language_tools: &LanguageTools,
    text_filters: &[CompiledFilter],
    anki_state: Option<Arc<AnkiState>>,
) -> Result<(Vec<Term>, FilterResult, Vec<Sentence>, f32), YomineError> {
    let total_start = Instant::now();

    if !text_filters.is_empty() {
        for sentence in &mut sentences {
            sentence.text = apply_to_text(text_filters, &sentence.text);
        }
        sentences.retain(|s| !s.text.is_empty());
        for (id, sentence) in sentences.iter_mut().enumerate() {
            sentence.id = id;
        }
    }

    // Extract and deduplicate terms
    let mut terms = extract_words_with(
        language_tools.tokenizer.new_worker(),
        &mut sentences,
        &language_tools.frequency_manager,
        &language_tools.term_options,
    );

    terms.sort_by(|a, b| {
        a.lemma_form.cmp(&b.lemma_form).then_with(|| a.lemma_reading.cmp(&b.lemma_reading))
    });
    terms.dedup_by(|a, b| {
        a.lemma_form == b.lemma_form
            && a.lemma_reading.to_hiragana() == b.lemma_reading.to_hiragana()
    });
    println!("Extracted {} unique terms", terms.len());

    for term in &mut terms {
        term.jlpt_level =
            language_tools.jlpt.level_for(&term.lemma_form, &term.lemma_reading.to_hiragana());
    }

    // Apply filters using the cached Anki snapshot for a fast, offline-safe load.
    // The GUI refreshes against live Anki in the background when connected.
    let filter_result =
        apply_filters(terms, language_tools, AnkiFilter::Snapshot(anki_state)).await?;

    // Reconstruct base_terms from all three sets, gathering comprehension metrics from each
    let mut base_terms = Vec::new();
    base_terms.extend(filter_result.terms.iter().cloned());
    base_terms.extend(filter_result.anki_filtered.iter().cloned());
    base_terms.extend(filter_result.ignore_filtered.iter().cloned());

    for sentence in &mut sentences {
        calculate_sentence_comprehension(sentence, &base_terms);
    }

    let file_comprehension = if !sentences.is_empty() {
        sentences.iter().map(|s| s.comprehension).sum::<f32>() / sentences.len() as f32
    } else {
        0.0
    };

    println!("Overall comprehension: {:.1}%", file_comprehension * 100.0);
    println!("Processing completed ({:.1}s)", total_start.elapsed().as_secs_f32());

    Ok((base_terms, filter_result, sentences, file_comprehension))
}

fn apply_ignore_filter(
    base_terms: Vec<Term>,
    language_tools: &LanguageTools,
) -> Result<(Vec<Term>, Vec<Term>), YomineError> {
    let ignore_list = language_tools
        .ignore_list
        .lock()
        .map_err(|_| YomineError::Custom("Failed to lock ignore list".to_string()))?;

    let (remaining, ignored): (Vec<Term>, Vec<Term>) =
        base_terms.into_iter().partition(|t| !ignore_list.contains(&t.lemma_form));

    Ok((remaining, ignored))
}

fn partition_loanwords(terms: Vec<Term>, mark_loanwords_known: bool) -> (Vec<Term>, Vec<Term>) {
    if !mark_loanwords_known {
        return (terms, Vec::new());
    }
    let mut remaining = Vec::new();
    let mut known_loanwords = Vec::new();
    for mut term in terms {
        if term.is_loanword() {
            term.possible_known_match = None;
            term.comprehension = 1.0;
            known_loanwords.push(term);
        } else {
            remaining.push(term);
        }
    }
    (remaining, known_loanwords)
}

pub async fn apply_filters(
    base_terms: Vec<Term>,
    language_tools: &LanguageTools,
    anki_filter: AnkiFilter,
) -> Result<FilterResult, YomineError> {
    let (not_ignored, mut ignore_filtered) = apply_ignore_filter(base_terms, language_tools)?;

    // Set comprehension = 1.0 for all ignored terms
    for term in &mut ignore_filtered {
        term.comprehension = 1.0;
    }

    let (candidates, mut loanword_known) =
        partition_loanwords(not_ignored, language_tools.mark_loanwords_known);

    // Apply Anki filtering
    let (unknown_terms, mut anki_filtered): (Vec<Term>, Vec<Term>) = match anki_filter {
        AnkiFilter::KnownLemmas(known) => candidates
            .into_iter()
            .partition(|t| t.possible_known_match.is_some() || !known.contains(&t.lemma_form)),
        AnkiFilter::Snapshot(Some(state)) => state.filter_existing_terms(candidates),
        AnkiFilter::Snapshot(None) => (
            candidates
                .into_iter()
                .map(|mut term| {
                    term.possible_known_match = None;
                    term.comprehension = 0.0;
                    term
                })
                .collect(),
            Vec::new(),
        ),
    };
    anki_filtered.append(&mut loanword_known);

    Ok(FilterResult { terms: unknown_terms, anki_filtered, ignore_filtered })
}

/// Re-filters after Anki changed, moving terms only between unknown (`shown`) and known
/// (`known_lemmas`). What the ignore list filtered stays filtered, and shown terms that
/// `keep` holds stay shown, until the next full `apply_filters`.
pub fn refilter_known(
    base_terms: Vec<Term>,
    shown: &[Term],
    known_lemmas: &HashSet<String>,
    keep: impl Fn(&Term) -> bool,
    state: &AnkiState,
    mark_loanwords_known: bool,
) -> FilterResult {
    let key = |t: &Term| (t.lemma_form.clone(), t.lemma_reading.clone());
    let shown: HashSet<_> = shown.iter().map(key).collect();
    let order: std::collections::HashMap<_, usize> =
        base_terms.iter().enumerate().map(|(i, t)| (key(t), i)).collect();
    let (mut terms, mut candidates, mut ignore_filtered) = (Vec::new(), Vec::new(), Vec::new());
    for term in base_terms {
        if shown.contains(&key(&term)) {
            if keep(&term) {
                terms.push(term);
            } else {
                candidates.push(term);
            }
        } else if known_lemmas.contains(&term.lemma_form) {
            candidates.push(term);
        } else {
            ignore_filtered.push(term);
        }
    }
    let (candidates, mut loanword_known) = partition_loanwords(candidates, mark_loanwords_known);
    let (unknown, mut anki_filtered) = state.filter_existing_terms(candidates);
    anki_filtered.append(&mut loanword_known);
    terms.extend(unknown);
    terms.sort_by_key(|t| order.get(&key(t)).copied());
    FilterResult { terms, anki_filtered, ignore_filtered }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::models::{
        LoanSource,
        Term,
    };

    fn dummy_term(lemma: &str, loanword: bool) -> Term {
        let mut t = Term::from_slice(&[]);
        t.lemma_form = lemma.into();
        t.lemma_reading = lemma.into();
        if loanword {
            t.auto_skip.set_loan_source(LoanSource::English);
        }
        t
    }

    #[test]
    fn partition_loanwords_marks_foreign_terms_known_only_when_enabled() {
        let (rem_off, known_off) =
            partition_loanwords(vec![dummy_term("ゲーム", true), dummy_term("猫", false)], false);
        assert_eq!(rem_off.len(), 2);
        assert!(known_off.is_empty());

        let (rem_on, known_on) =
            partition_loanwords(vec![dummy_term("ゲーム", true), dummy_term("猫", false)], true);
        assert_eq!(rem_on.len(), 1);
        assert_eq!(rem_on[0].lemma_form, "猫");
        assert_eq!(known_on.len(), 1);
        assert_eq!(known_on[0].lemma_form, "ゲーム");
        assert_eq!(known_on[0].comprehension, 1.0);
    }
}
