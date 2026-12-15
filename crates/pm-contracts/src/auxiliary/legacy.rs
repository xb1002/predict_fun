use super::*;

fn invalid() -> ContractError {
    ContractError::invalid("native_fill", "缺少可核实的成交、费用或身份字段")
}
pub fn decode_fill(
    row: &Value,
    encoding: Encoding,
    run: &RunIdentity,
    market: &MarketKey,
) -> Result<Option<FillFact>> {
    let kind = row["kind"].as_str().unwrap_or("");
    if !encoding.accepts(kind) {
        return Ok(None);
    }
    if kind == "fill_fact" {
        let fact: FillFact = serde_json::from_value(row["data"].clone())?;
        fact.validate()?;
        if fact.identity != *market || fact.run.instance_id != run.instance_id {
            return Err(invalid());
        }
        return Ok(Some(fact));
    }
    Ok(None)
}
