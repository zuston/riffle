//! Keep Kubernetes quantities intact for manifests, compare exact decimal values locally.
use std::{collections::BTreeMap, str::FromStr, sync::LazyLock};

use anyhow::{Result, bail, ensure};
use bigdecimal::BigDecimal;
use regex::Regex;
use serde::Deserialize;
use serde_json::Value;

static QUANTITY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^\+?([0-9]+(?:\.[0-9]*)?|\.[0-9]+)([KMGTPE]i|[numkMGTPE]|[eE][+-]?[0-9]+)?$")
        .unwrap()
});

pub fn quantity(raw: &str) -> Result<BigDecimal> {
    ensure!(raw.len() <= 64, "quantity is too long");
    let Some(parts) = QUANTITY.captures(raw) else {
        bail!("invalid Kubernetes quantity {raw}")
    };
    let number = BigDecimal::from_str(&parts[1])?;
    let unit = parts.get(2).map_or("", |v| v.as_str());
    if let Some(prefix) = unit.strip_suffix('i') {
        let power = "KMGTPE".find(prefix).unwrap() + 1;
        return Ok(number * BigDecimal::from(1_u64 << (10 * power)));
    }
    let exponent = match unit {
        "n" => -9,
        "u" => -6,
        "m" => -3,
        "" => 0,
        "k" => 3,
        "M" => 6,
        "G" => 9,
        "T" => 12,
        "P" => 15,
        "E" => 18,
        _ => unit[1..].parse::<i64>()?,
    };
    ensure!(
        (-1000..=1000).contains(&exponent),
        "invalid quantity exponent"
    );
    Ok(number * BigDecimal::new(1.into(), -exponent))
}

type Amounts = BTreeMap<String, String>;

fn amounts<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Amounts, D::Error> {
    use serde::de::Error;
    BTreeMap::<String, Value>::deserialize(d)?
        .into_iter()
        .map(|(key, v)| {
            let value = match v {
                Value::Number(n) if n.is_u64() => n.to_string(),
                Value::String(s) => s,
                _ => {
                    return Err(D::Error::custom(
                        "expected integer or string resource quantity",
                    ));
                }
            };
            let minimum = match key.as_str() {
                "cpu" => BigDecimal::new(1.into(), 3),
                "memory" => BigDecimal::from(1),
                _ => {
                    return Err(D::Error::custom(
                        "only cpu and memory resources are supported",
                    ));
                }
            };
            if quantity(&value).map_err(D::Error::custom)? < minimum {
                return Err(D::Error::custom(format!(
                    "{key} must be at least {minimum}"
                )));
            }
            Ok((key, value))
        })
        .collect()
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ComputeResources {
    #[serde(deserialize_with = "amounts")]
    pub requests: Amounts,
    #[serde(deserialize_with = "amounts")]
    pub limits: Amounts,
}

impl ComputeResources {
    pub fn validate(&self) -> Result<()> {
        for (key, request) in &self.requests {
            if let Some(limit) = self.limits.get(key) {
                ensure!(
                    quantity(request)? <= quantity(limit)?,
                    "requests.{key} must not exceed limits.{key}"
                );
            }
        }
        Ok(())
    }

    pub fn effective_requests(&self, memory: String) -> Amounts {
        let mut result = BTreeMap::from([("cpu".into(), "100m".into()), ("memory".into(), memory)]);
        result.extend(self.limits.clone());
        result.extend(self.requests.clone());
        result
    }
}
