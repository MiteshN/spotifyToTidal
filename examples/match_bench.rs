//! Runs the matcher over labelled cases, one JSON object a line, and prints what it chose for each.
//!
//! `cargo run --release --example match_bench -- cases.jsonl [--why | --queries]`

use spotify_to_tidal::matching::{Confidence, Matcher, Song, queries::queries};

fn song(v: &serde_json::Value) -> Song {
    Song {
        title: v["title"].as_str().unwrap_or_default().into(),
        artists: v["artists"].as_array().into_iter().flatten().filter_map(|a| a.as_str().map(Into::into)).collect(),
        album: v["album"].as_str().unwrap_or_default().into(),
        duration_ms: v["durationMs"].as_u64(),
        isrc: v["isrc"].as_str().map(Into::into),
        explicit: v["explicit"].as_bool(),
        ..Song::default()
    }
}

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().ok_or_else(|| anyhow::anyhow!("usage: match_bench cases.jsonl [--why]"))?;
    let mode = args.next().unwrap_or_default();
    let why = mode == "--why";
    for line in std::fs::read_to_string(path)?.lines().filter(|l| !l.trim().is_empty()) {
        let case: serde_json::Value = serde_json::from_str(line)?;
        if mode == "--queries" {
            println!("{}", serde_json::json!({ "id": case["id"], "queries": queries(&song(&case["source"])) }));
            continue;
        }
        let candidates: Vec<Song> = case["candidates"].as_array().into_iter().flatten().map(song).collect();
        let id = case["id"].as_str().unwrap_or_default();
        let (chosen, band, reason) = match Matcher::default().best(&song(&case["source"]), &candidates) {
            Some((i, v)) => (i.to_string(), if v.confidence == Confidence::Sure { "sure" } else { "review" }, v.reason),
            None => ("none".into(), "none", ""),
        };
        if why { println!("{id}\t{chosen}\t{band}\t{reason}") } else { println!("{id}\t{chosen}\t{band}") }
    }
    Ok(())
}
