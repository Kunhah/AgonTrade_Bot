//! Dataset registry: resolves (namespace, symbol, kind) to concrete sources
//! and answers "what data exists?" for the research catalog.
//!
//! Tenant-safety invariants (enforced here, re-checked at the API layer):
//! `Namespace::Core` resolves ONLY inside the shared corpus root and never
//! scans `user_*` directories; `Namespace::User` resolves ONLY inside that
//! user's `user_{id}/` subtree.

use std::path::{Path, PathBuf};

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};

use crate::data::series::SeriesKind;
use crate::data::spec::{FeatureSpec, Namespace};

/// One discoverable series for a symbol (or the shared macro corpus).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogEntry {
    pub kind: SeriesKind,
    /// Human handle: the symbol, macro series name, or user dataset slug.
    pub name: String,
    /// Feature columns this series yields with default params.
    pub columns: Vec<String>,
    pub first_ms: Option<i64>,
    pub last_ms: Option<i64>,
    /// Row count where cheap to compute (small series); None for kline dirs.
    pub rows: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct DataRegistry {
    root: String,
}

impl DataRegistry {
    pub fn new(root: impl Into<String>) -> Self {
        Self { root: root.into() }
    }

    /// The corpus root a namespace may touch. User roots live under
    /// `user_{id}/` inside the shared volume but are disjoint from every core
    /// scan; the returned path is canonical-by-construction (no user input).
    pub fn data_dir(&self, ns: &Namespace) -> String {
        match ns {
            Namespace::Core => self.root.clone(),
            Namespace::User { user_id } => {
                Path::new(&self.root)
                    .join(format!("user_{user_id}"))
                    .to_string_lossy()
                    .into_owned()
            }
        }
    }

    pub fn root(&self) -> &str {
        &self.root
    }

    /// Everything discoverable for `symbol` in the core corpus plus (when a
    /// user namespace is given) that user's datasets. Missing directories are
    /// simply absent from the result — an empty catalog is not an error.
    pub fn catalog(&self, ns: &Namespace, symbol: &str) -> Result<Vec<CatalogEntry>> {
        if symbol.is_empty()
            || !symbol
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        {
            bail!("invalid symbol");
        }
        let mut out = Vec::new();
        let sym_dir = Path::new(&self.root).join(symbol);

        for (dir, kind) in [
            ("5m", SeriesKind::Klines),
            ("perp_5m", SeriesKind::PerpKlines),
        ] {
            let d = sym_dir.join(dir);
            if d.is_dir() {
                let (first, last) = kline_dir_span(&d);
                out.push(CatalogEntry {
                    kind,
                    name: symbol.to_string(),
                    columns: Vec::new(),
                    first_ms: first,
                    last_ms: last,
                    rows: None,
                });
            }
        }

        for (rel, kind) in [
            (format!("funding/{symbol}-funding.csv"), SeriesKind::Funding),
            (format!("open_interest/{symbol}-oi.csv"), SeriesKind::OpenInterest),
            (format!("liquidations/{symbol}-liq.csv"), SeriesKind::Liquidations),
        ] {
            let f = sym_dir.join(&rel);
            if f.is_file() {
                let (first, last, rows) = csv_time_span(&f);
                out.push(CatalogEntry {
                    kind,
                    name: symbol.to_string(),
                    columns: FeatureSpec::new(kind).column_names(),
                    first_ms: first,
                    last_ms: last,
                    rows,
                });
            }
        }

        // TakerFlow and Basis are derived (kline flow columns / spot vs perp),
        // so advertise them when their inputs exist.
        if sym_dir.join("5m").is_dir() {
            out.push(CatalogEntry {
                kind: SeriesKind::TakerFlow,
                name: symbol.to_string(),
                columns: FeatureSpec::new(SeriesKind::TakerFlow).column_names(),
                first_ms: None,
                last_ms: None,
                rows: None,
            });
        }
        if sym_dir.join("5m").is_dir() && sym_dir.join("perp_5m").is_dir() {
            out.push(CatalogEntry {
                kind: SeriesKind::Basis,
                name: symbol.to_string(),
                columns: FeatureSpec::new(SeriesKind::Basis).column_names(),
                first_ms: None,
                last_ms: None,
                rows: None,
            });
        }

        let macro_dir = Path::new(&self.root).join("macro");
        if macro_dir.is_dir() {
            let mut files: Vec<PathBuf> = std::fs::read_dir(&macro_dir)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("csv"))
                .collect();
            files.sort();
            for f in files {
                let series = f
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or_default()
                    .to_string();
                if series.is_empty() {
                    continue;
                }
                let (first, last, rows) = csv_time_span(&f);
                let spec = FeatureSpec {
                    dataset: Some(series.clone()),
                    ..FeatureSpec::new(SeriesKind::Macro)
                };
                out.push(CatalogEntry {
                    kind: SeriesKind::Macro,
                    name: series,
                    columns: spec.column_names(),
                    first_ms: first,
                    last_ms: last,
                    rows,
                });
            }
        }

        if let Namespace::User { .. } = ns {
            let user_dir = Path::new(&self.data_dir(ns)).to_path_buf();
            if user_dir.is_dir() {
                let mut files: Vec<PathBuf> = std::fs::read_dir(&user_dir)?
                    .filter_map(|e| e.ok().map(|e| e.path()))
                    .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("csv"))
                    .collect();
                files.sort();
                for f in files {
                    let slug = f
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .unwrap_or_default()
                        .to_string();
                    if slug.is_empty() {
                        continue;
                    }
                    let (first, last, rows) = csv_time_span(&f);
                    out.push(CatalogEntry {
                        kind: SeriesKind::Custom,
                        name: slug,
                        // Column names need the dataset's header; the API layer
                        // fills them from Postgres metadata.
                        columns: Vec::new(),
                        first_ms: first,
                        last_ms: last,
                        rows,
                    });
                }
            }
        }

        Ok(out)
    }
}

/// First/last bar open time across a sorted monthly kline dir, by peeking the
/// first line of the first file and the last line of the last file.
fn kline_dir_span(dir: &Path) -> (Option<i64>, Option<i64>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return (None, None);
    };
    let mut files: Vec<PathBuf> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().and_then(|x| x.to_str()) == Some("csv"))
        .collect();
    files.sort();
    let first = files.first().and_then(|f| first_time_in_csv(f));
    let last = files.last().and_then(|f| last_time_in_csv(f));
    (first, last)
}

/// (first_ms, last_ms, rows) for a small single-file series. Reads the whole
/// file (these are settlement/daily/event files, not kline corpora).
fn csv_time_span(path: &Path) -> (Option<i64>, Option<i64>, Option<u64>) {
    let Ok(text) = std::fs::read_to_string(path) else {
        return (None, None, None);
    };
    let mut first = None;
    let mut last = None;
    let mut rows = 0u64;
    for line in text.lines() {
        let Some(tok) = line.split(',').next() else { continue };
        let Ok(t) = tok.trim().parse::<i64>() else {
            // FRED files stamp dates, not ms — fall back to counting only.
            if !line.trim().is_empty() && !line.starts_with("observation_date") {
                rows += 1;
            }
            continue;
        };
        let t = crate::data::kline::normalize_ts_ms(t);
        rows += 1;
        if first.is_none() {
            first = Some(t);
        }
        last = Some(t);
    }
    (first, last, Some(rows))
}

fn first_time_in_csv(path: &Path) -> Option<i64> {
    let text = std::fs::read_to_string(path).ok()?;
    for line in text.lines() {
        if let Some(tok) = line.split(',').next() {
            if let Ok(t) = tok.trim().parse::<i64>() {
                return Some(crate::data::kline::normalize_ts_ms(t));
            }
        }
    }
    None
}

fn last_time_in_csv(path: &Path) -> Option<i64> {
    let text = std::fs::read_to_string(path).ok()?;
    for line in text.lines().rev() {
        if let Some(tok) = line.split(',').next() {
            if let Ok(t) = tok.trim().parse::<i64>() {
                return Some(crate::data::kline::normalize_ts_ms(t));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn user_namespace_resolves_inside_user_subtree_only() {
        let reg = DataRegistry::new("/srv/past_data");
        let uid = Uuid::nil();
        let dir = reg.data_dir(&Namespace::User { user_id: uid });
        assert!(dir.starts_with("/srv/past_data/user_"));
        assert_eq!(reg.data_dir(&Namespace::Core), "/srv/past_data");
    }

    #[test]
    fn catalog_rejects_path_traversal_symbols() {
        let reg = DataRegistry::new("/srv/past_data");
        assert!(reg.catalog(&Namespace::Core, "../etc").is_err());
        assert!(reg.catalog(&Namespace::Core, "").is_err());
        assert!(reg.catalog(&Namespace::Core, "BTC/../..").is_err());
    }
}
