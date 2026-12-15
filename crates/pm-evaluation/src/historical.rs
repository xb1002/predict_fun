use crate::{
    Result,
    reports::{self, EvaluationConfig, Report},
    samples::MarketData,
    storage,
};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub fn files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut paths = fs::read_dir(root)?
        .map(|e| e.map(|e| e.path()))
        .collect::<std::io::Result<Vec<_>>>()?;
    paths.retain(|p| {
        p.file_name()
            .is_some_and(|n| n.to_string_lossy().ends_with(".market.json"))
    });
    paths.sort();
    Ok(paths)
}
pub fn normalised(root: &Path, config: &EvaluationConfig) -> Result<Report> {
    let paths = files(root)?;
    anyhow::ensure!(!paths.is_empty(), "没有 .market.json 输入");
    config.validate()?;
    let mut contributions = vec![];
    for p in paths {
        let mut data: MarketData = storage::read_json(&p)?;
        crate::sampling::resample(&mut data, config.historical_sample_interval_ms)?;
        if config.query.matches_market(&data.market) {
            contributions.push(reports::contribute(&data, config)?);
        }
    }
    reports::finish(contributions, config)
}
