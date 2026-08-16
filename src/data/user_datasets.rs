//! User-uploaded dataset ingest + loading (`Namespace::User`, `SeriesKind::Custom`).
//!
//! Ingest normalizes an arbitrary CSV into the canonical on-disk form
//! `time_ms,<col>,<col>,…` under `past_data/user_{user_id}/{slug}.csv`, and
//! REJECTS anything that could poison research downstream: non-monotonic
//! timestamps, non-numeric cells, silly column counts, oversized files.
//! Timestamps are treated as observation times; consumers should still set
//! `publish_lag_ms` on their specs when the data's stamps are optimistic.
//!
//! Tenant safety: slugs are `^[a-z0-9_]{1,64}$` (checked here AND by the
//! Postgres constraint), and every path is verified to stay under the user's
//! own subtree after joining.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use serde::{Deserialize, Serialize};

use crate::data::kline::normalize_ts_ms;
use crate::data::series::ScalarPoint;

pub const MAX_COLUMNS: usize = 16;

/// Optional ingest mapping. Column references are a header name or a 0-based
/// index (as a string). Without a mapping: first column = time, every other
/// header becomes a column (name sanitized).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct UserCsvMapping {
    /// Header/index of the timestamp column. Empty = first column.
    pub time: String,
    /// out_name → header/index. Empty = take every non-time column.
    pub columns: HashMap<String, String>,
}

/// What ingest measured — becomes the Postgres metadata row.
#[derive(Debug, Clone, Serialize)]
pub struct IngestReport {
    pub columns: Vec<String>,
    pub row_count: u64,
    pub size_bytes: u64,
    pub first_time_ms: i64,
    pub last_time_ms: i64,
}

/// Per-tier ingest limits, enforced at the API layer.
#[derive(Debug, Clone, Copy)]
pub struct IngestCaps {
    pub max_rows: u64,
    pub max_bytes: u64,
}

pub fn valid_slug(slug: &str) -> bool {
    !slug.is_empty()
        && slug.len() <= 64
        && slug
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

fn sanitize_column_name(raw: &str) -> String {
    let mut out: String = raw
        .trim()
        .chars()
        .map(|c| {
            let c = c.to_ascii_lowercase();
            if c.is_ascii_lowercase() || c.is_ascii_digit() { c } else { '_' }
        })
        .collect();
    out.truncate(32);
    if out.is_empty() || out.chars().next().is_some_and(|c| c.is_ascii_digit()) {
        out = format!("c_{out}");
        out.truncate(32);
    }
    out
}

fn resolve_column(headers: &[String], selector: &str) -> Result<usize> {
    if let Ok(idx) = selector.trim().parse::<usize>() {
        if idx < headers.len() {
            return Ok(idx);
        }
        bail!("column index {idx} out of range ({} columns)", headers.len());
    }
    headers
        .iter()
        .position(|h| h.trim().eq_ignore_ascii_case(selector.trim()))
        .ok_or_else(|| anyhow!("column \"{selector}\" not found in header"))
}

/// Parse+validate a raw upload and produce the normalized CSV text plus its
/// metadata. Rejections carry actionable messages (they go straight to the UI).
pub fn normalize_user_csv(
    raw: &str,
    mapping: &UserCsvMapping,
    caps: IngestCaps,
) -> Result<(String, IngestReport)> {
    if raw.len() as u64 > caps.max_bytes {
        bail!(
            "file is {} bytes, over the {} byte limit for your tier",
            raw.len(),
            caps.max_bytes
        );
    }
    let mut lines = raw.lines().filter(|l| !l.trim().is_empty());
    let header_line = lines.next().ok_or_else(|| anyhow!("empty file"))?;
    let headers: Vec<String> = header_line.split(',').map(|h| h.trim().to_string()).collect();
    if headers.len() < 2 {
        bail!("need a header row with a time column and at least one value column");
    }

    let time_idx = if mapping.time.trim().is_empty() {
        0
    } else {
        resolve_column(&headers, &mapping.time)?
    };

    // (out_name, source_idx), deterministic order.
    let mut cols: Vec<(String, usize)> = if mapping.columns.is_empty() {
        headers
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != time_idx)
            .map(|(i, h)| (sanitize_column_name(h), i))
            .collect()
    } else {
        let mut pairs: Vec<(&String, &String)> = mapping.columns.iter().collect();
        pairs.sort();
        pairs
            .into_iter()
            .map(|(out, sel)| Ok((sanitize_column_name(out), resolve_column(&headers, sel)?)))
            .collect::<Result<Vec<_>>>()?
    };
    cols.retain(|(_, i)| *i != time_idx);
    if cols.is_empty() {
        bail!("no value columns selected");
    }
    if cols.len() > MAX_COLUMNS {
        bail!("{} columns selected; max {MAX_COLUMNS}", cols.len());
    }
    {
        let mut names: Vec<&str> = cols.iter().map(|(n, _)| n.as_str()).collect();
        names.sort_unstable();
        names.dedup();
        if names.len() != cols.len() {
            bail!("column names collide after sanitizing — provide an explicit mapping");
        }
    }

    let mut out = String::with_capacity(raw.len());
    out.push_str("time_ms");
    for (name, _) in &cols {
        out.push(',');
        out.push_str(name);
    }
    out.push('\n');

    let mut rows = 0u64;
    let mut prev_t = i64::MIN;
    let mut first_t = None;
    for (line_no, line) in lines.enumerate() {
        let cells: Vec<&str> = line.split(',').collect();
        if cells.len() != headers.len() {
            bail!(
                "row {} has {} cells, header has {} — ragged rows are rejected",
                line_no + 2,
                cells.len(),
                headers.len()
            );
        }
        let t_raw = cells[time_idx].trim();
        // Accept unix seconds / ms / µs / ns; ISO dates are out of scope v1.
        let t_num = t_raw
            .parse::<i64>()
            .map_err(|_| anyhow!("row {}: time \"{t_raw}\" is not a unix timestamp", line_no + 2))?;
        let t = if t_num.abs() < 100_000_000_000 { t_num * 1000 } else { normalize_ts_ms(t_num) };
        if t <= prev_t {
            bail!(
                "row {}: time {} not strictly increasing (previous {})",
                line_no + 2,
                t,
                prev_t
            );
        }
        prev_t = t;
        first_t.get_or_insert(t);

        out.push_str(&t.to_string());
        for (name, idx) in &cols {
            let cell = cells[*idx].trim();
            let v: f64 = cell.parse().map_err(|_| {
                anyhow!("row {}: column \"{name}\" value \"{cell}\" is not numeric", line_no + 2)
            })?;
            if !v.is_finite() {
                bail!("row {}: column \"{name}\" is not finite", line_no + 2);
            }
            out.push(',');
            out.push_str(&v.to_string());
        }
        out.push('\n');

        rows += 1;
        if rows > caps.max_rows {
            bail!("more than {} rows — over your tier's limit", caps.max_rows);
        }
    }
    if rows < 2 {
        bail!("need at least 2 data rows");
    }

    let report = IngestReport {
        columns: cols.into_iter().map(|(n, _)| n).collect(),
        row_count: rows,
        size_bytes: out.len() as u64,
        first_time_ms: first_t.unwrap_or(0),
        last_time_ms: prev_t,
    };
    Ok((out, report))
}

/// The user's dataset directory under the corpus root; canonical-by-construction.
pub fn user_dataset_dir(root: &str, user_id: uuid::Uuid) -> PathBuf {
    Path::new(root).join(format!("user_{user_id}"))
}

/// Persist a normalized dataset, refusing anything that escapes the user's
/// subtree (defense in depth on top of the slug regex).
pub fn write_user_dataset(
    root: &str,
    user_id: uuid::Uuid,
    slug: &str,
    normalized_csv: &str,
) -> Result<PathBuf> {
    if !valid_slug(slug) {
        bail!("invalid slug (want ^[a-z0-9_]{{1,64}}$)");
    }
    let dir = user_dataset_dir(root, user_id);
    std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
    let path = dir.join(format!("{slug}.csv"));
    let canon_dir = dir.canonicalize()?;
    // The file may not exist yet; canonicalize its parent instead.
    let parent = path.parent().ok_or_else(|| anyhow!("no parent"))?.canonicalize()?;
    if parent != canon_dir {
        bail!("dataset path escapes the user directory");
    }
    std::fs::write(&path, normalized_csv).with_context(|| format!("writing {}", path.display()))?;
    Ok(path)
}

pub fn delete_user_dataset(root: &str, user_id: uuid::Uuid, slug: &str) -> Result<()> {
    if !valid_slug(slug) {
        bail!("invalid slug");
    }
    let path = user_dataset_dir(root, user_id).join(format!("{slug}.csv"));
    std::fs::remove_file(&path).with_context(|| format!("deleting {}", path.display()))?;
    Ok(())
}

/// Load one column of a normalized user dataset as scalar points.
pub fn load_user_dataset_column(
    root: &str,
    user_id: uuid::Uuid,
    slug: &str,
    column: &str,
) -> Result<Vec<ScalarPoint>> {
    if !valid_slug(slug) {
        bail!("invalid slug");
    }
    let path = user_dataset_dir(root, user_id).join(format!("{slug}.csv"));
    let text = std::fs::read_to_string(&path)
        .with_context(|| format!("reading dataset {}", path.display()))?;
    let mut lines = text.lines();
    let header = lines.next().ok_or_else(|| anyhow!("empty dataset"))?;
    let headers: Vec<&str> = header.split(',').collect();
    let col_idx = headers
        .iter()
        .position(|h| *h == column)
        .ok_or_else(|| anyhow!("column \"{column}\" not in dataset {slug}"))?;
    let mut out = Vec::new();
    for line in lines {
        let cells: Vec<&str> = line.split(',').collect();
        if cells.len() != headers.len() {
            continue;
        }
        let (Ok(t), Ok(v)) = (cells[0].parse::<i64>(), cells[col_idx].parse::<f64>()) else {
            continue;
        };
        out.push(ScalarPoint { time_ms: t, value: v });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const CAPS: IngestCaps = IngestCaps { max_rows: 1000, max_bytes: 1_000_000 };

    #[test]
    fn normalizes_headers_and_seconds_timestamps() {
        let raw = "date,My Signal,Other-Col\n1700000000,1.5,2\n1700000060,2.5,3\n";
        let (csv, report) = normalize_user_csv(raw, &UserCsvMapping::default(), CAPS).unwrap();
        assert_eq!(report.columns, vec!["my_signal", "other_col"]);
        assert_eq!(report.row_count, 2);
        assert_eq!(report.first_time_ms, 1_700_000_000_000);
        assert!(csv.starts_with("time_ms,my_signal,other_col\n1700000000000,1.5,2\n"));
    }

    #[test]
    fn rejects_non_monotonic_and_non_numeric() {
        let backwards = "t,v\n1700000000000,1\n1600000000000,2\n";
        assert!(normalize_user_csv(backwards, &UserCsvMapping::default(), CAPS)
            .unwrap_err()
            .to_string()
            .contains("strictly increasing"));

        let text = "t,v\n1700000000000,hello\n1700000060000,2\n";
        assert!(normalize_user_csv(text, &UserCsvMapping::default(), CAPS)
            .unwrap_err()
            .to_string()
            .contains("not numeric"));
    }

    #[test]
    fn enforces_row_cap() {
        let mut raw = String::from("t,v\n");
        for i in 0..1002 {
            raw.push_str(&format!("{},{}\n", 1_700_000_000_000i64 + i * 1000, i));
        }
        assert!(normalize_user_csv(&raw, &UserCsvMapping::default(), CAPS)
            .unwrap_err()
            .to_string()
            .contains("rows"));
    }

    #[test]
    fn mapping_selects_and_renames() {
        let raw = "when,a,b,c\n1700000000,1,2,3\n1700000060,4,5,6\n";
        let mapping = UserCsvMapping {
            time: "when".into(),
            columns: HashMap::from([("mycol".to_string(), "b".to_string())]),
        };
        let (_, report) = normalize_user_csv(raw, &mapping, CAPS).unwrap();
        assert_eq!(report.columns, vec!["mycol"]);
    }

    #[test]
    fn slug_validation_blocks_traversal() {
        assert!(valid_slug("my_data_1"));
        assert!(!valid_slug("../etc"));
        assert!(!valid_slug("My-Data"));
        assert!(!valid_slug(""));
    }

    #[test]
    fn write_load_delete_roundtrip_stays_in_user_dir() {
        let root = std::env::temp_dir().join(format!("uds_test_{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let root = root.to_str().unwrap().to_string();
        let uid = uuid::Uuid::nil();

        let raw = "t,v\n1700000000,1.5\n1700000060,2.5\n";
        let (csv, _) = normalize_user_csv(raw, &UserCsvMapping::default(), CAPS).unwrap();
        write_user_dataset(&root, uid, "myset", &csv).unwrap();

        let pts = load_user_dataset_column(&root, uid, "myset", "v").unwrap();
        assert_eq!(pts.len(), 2);
        assert!((pts[0].value - 1.5).abs() < 1e-12);

        assert!(write_user_dataset(&root, uid, "../evil", &csv).is_err());
        delete_user_dataset(&root, uid, "myset").unwrap();
        std::fs::remove_dir_all(std::path::Path::new(&root)).ok();
    }
}
