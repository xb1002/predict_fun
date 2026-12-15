use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Bucket {
    pub weight: f64,
    pub probability_sum: f64,
    pub label_sum: f64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct ScoreSums {
    pub rows: u64,
    pub clipped: u64,
    pub weight: f64,
    pub brier: f64,
    pub log_loss: f64,
    pub probability: f64,
    pub label: f64,
    // Edge 统计没有校准桶；保持旧序列化数组，只在实际观测时分配。
    #[serde(with = "calibration_buckets")]
    pub buckets: Option<Box<[Bucket; 10]>>,
}

mod calibration_buckets {
    use super::*;

    pub fn serialize<S: serde::Serializer>(
        buckets: &Option<Box<[Bucket; 10]>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        buckets
            .as_deref()
            .unwrap_or(&[Bucket::default(); 10])
            .serialize(serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Box<[Bucket; 10]>>, D::Error> {
        let buckets = <[Bucket; 10]>::deserialize(deserializer)?;
        Ok(buckets
            .iter()
            .any(|b| {
                b.weight.to_bits() != 0
                    || b.probability_sum.to_bits() != 0
                    || b.label_sum.to_bits() != 0
            })
            .then(|| Box::new(buckets)))
    }
}
impl ScoreSums {
    pub fn observe(&mut self, p: f64, y: f64, epsilon: f64) {
        self.observe_scored(Observation::new(p, y, epsilon));
    }
    pub fn observe_scored(&mut self, o: Observation) {
        let Observation {
            p,
            y,
            brier,
            log_loss,
            clipped,
        } = o;
        self.rows += 1;
        self.clipped += u64::from(clipped);
        self.weight += 1.0;
        self.brier += brier;
        self.log_loss += log_loss;
        self.probability += p;
        self.label += y;
        let buckets = self.buckets.get_or_insert_with(Default::default);
        let bucket = &mut buckets[((p * 10.0).floor() as usize).min(9)];
        bucket.weight += 1.0;
        bucket.probability_sum += p;
        bucket.label_sum += y;
    }
    pub fn merge(&mut self, s: &Self, scale: f64) {
        self.rows += s.rows;
        self.clipped += s.clipped;
        self.weight += s.weight * scale;
        self.brier += s.brier * scale;
        self.log_loss += s.log_loss * scale;
        self.probability += s.probability * scale;
        self.label += s.label * scale;
        if let Some(buckets) = &s.buckets {
            for (a, b) in self
                .buckets
                .get_or_insert_with(Default::default)
                .iter_mut()
                .zip(buckets.iter())
            {
                a.weight += b.weight * scale;
                a.probability_sum += b.probability_sum * scale;
                a.label_sum += b.label_sum * scale;
            }
        }
    }
    pub(crate) fn ece(&self) -> Option<f64> {
        (self.weight != 0.0).then(|| {
            self.buckets
                .as_deref()
                .unwrap_or(&[Bucket::default(); 10])
                .iter()
                .map(|b| (b.probability_sum - b.label_sum).abs())
                .sum::<f64>()
                / self.weight
        })
    }
    pub fn finish(&self) -> Option<Scores> {
        if self.weight == 0.0 {
            return None;
        }
        let empty = [Bucket::default(); 10];
        let buckets = self.buckets.as_deref().unwrap_or(&empty);
        let calibration = buckets
            .iter()
            .enumerate()
            .map(|(i, b)| CalibrationBucket {
                low: i as f64 / 10.0,
                high: (i + 1) as f64 / 10.0,
                weight: b.weight,
                probability: (b.weight > 0.0).then(|| b.probability_sum / b.weight),
                frequency: (b.weight > 0.0).then(|| b.label_sum / b.weight),
            })
            .collect();
        Some(Scores {
            rows: self.rows,
            clipped: self.clipped,
            brier: self.brier / self.weight,
            log_loss: self.log_loss / self.weight,
            ece: self.ece().unwrap(),
            mean_probability: self.probability / self.weight,
            frequency: self.label / self.weight,
            calibration,
        })
    }
}
#[derive(Clone, Copy)]
pub struct Observation {
    p: f64,
    y: f64,
    brier: f64,
    log_loss: f64,
    clipped: bool,
}
impl Observation {
    pub fn new(p: f64, y: f64, epsilon: f64) -> Self {
        let q = p.clamp(epsilon, 1.0 - epsilon);
        Self {
            p,
            y,
            brier: (p - y).powi(2),
            log_loss: -y * q.ln() - (1.0 - y) * (-q).ln_1p(),
            clipped: q != p,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct CalibrationBucket {
    pub low: f64,
    pub high: f64,
    pub weight: f64,
    pub probability: Option<f64>,
    pub frequency: Option<f64>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Scores {
    pub rows: u64,
    pub clipped: u64,
    pub brier: f64,
    pub log_loss: f64,
    pub ece: f64,
    pub mean_probability: f64,
    pub frequency: f64,
    pub calibration: Vec<CalibrationBucket>,
}
