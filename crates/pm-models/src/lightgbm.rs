//! 官方 LightGBM C API 绑定，支持回归训练、预测和原生文本模型往返。

use crate::{ModelError, Result, error::ensure};
use libloading::Library;
use ndarray::Array2;
use serde::{Deserialize, Serialize};
use std::{
    ffi::{CStr, CString, c_char, c_int, c_void},
    path::Path,
    ptr,
    sync::Arc,
};

type Handle = *mut c_void;
type DatasetCreate = unsafe extern "C" fn(
    *const c_void,
    c_int,
    i32,
    i32,
    c_int,
    *const c_char,
    Handle,
    *mut Handle,
) -> c_int;
type DatasetSetField =
    unsafe extern "C" fn(Handle, *const c_char, *const c_void, c_int, c_int) -> c_int;
type Free = unsafe extern "C" fn(Handle) -> c_int;
type BoosterCreate = unsafe extern "C" fn(Handle, *const c_char, *mut Handle) -> c_int;
type BoosterUpdate = unsafe extern "C" fn(Handle, *mut c_int) -> c_int;
type Predict = unsafe extern "C" fn(
    Handle,
    *const c_void,
    c_int,
    i32,
    i32,
    c_int,
    c_int,
    c_int,
    c_int,
    *const c_char,
    *mut i64,
    *mut f64,
) -> c_int;
type SaveString =
    unsafe extern "C" fn(Handle, c_int, c_int, c_int, i64, *mut i64, *mut c_char) -> c_int;
type LoadString = unsafe extern "C" fn(*const c_char, *mut c_int, *mut Handle) -> c_int;
type GetNumFeature = unsafe extern "C" fn(Handle, *mut c_int) -> c_int;
type LastError = unsafe extern "C" fn() -> *const c_char;

pub struct LightGbm {
    // library 最后释放；函数指针和所有 handle 的生命周期均受 Arc 保持。
    _library: Library,
    dataset_create: DatasetCreate,
    dataset_set_field: DatasetSetField,
    dataset_free: Free,
    booster_create: BoosterCreate,
    booster_update: BoosterUpdate,
    booster_free: Free,
    predict: Predict,
    save_string: SaveString,
    load_string: LoadString,
    get_num_feature: GetNumFeature,
    get_num_classes: GetNumFeature,
    last_error: LastError,
}

impl LightGbm {
    /// 动态库必须是可信的官方 LightGBM 4.6+ 原生库；不执行安装或路径回退。
    pub fn load(path: impl AsRef<Path>) -> Result<Arc<Self>> {
        #[cfg(windows)]
        {
            use std::{
                collections::BTreeMap,
                sync::{Mutex, OnceLock},
            };
            // vcomp 后台线程可能在最后一个 Rust handle 释放后继续执行。
            // Windows 上库保持到进程结束；Booster/Dataset 仍按所有权正常释放。
            static LIBRARIES: OnceLock<Mutex<BTreeMap<std::path::PathBuf, Arc<LightGbm>>>> =
                OnceLock::new();
            let path = path
                .as_ref()
                .canonicalize()
                .map_err(|e| ModelError::external("LightGBM 动态库路径", e))?;
            let mut libraries = LIBRARIES
                .get_or_init(Mutex::default)
                .lock()
                .map_err(|e| ModelError::Invalid(format!("LightGBM 库缓存锁损坏: {e}")))?;
            if let Some(api) = libraries.get(&path) {
                return Ok(api.clone());
            }
            let api = Self::load_library(&path)?;
            libraries.insert(path, api.clone());
            Ok(api)
        }
        #[cfg(not(windows))]
        {
            Self::load_library(path.as_ref())
        }
    }

    fn load_library(path: &Path) -> Result<Arc<Self>> {
        // SAFETY: 调用方提供可信本地原生库；ABI 依据官方 include/LightGBM/c_api.h。
        unsafe {
            let library = Library::new(path)
                .map_err(|error| ModelError::external("加载 LightGBM 动态库", error))?;
            macro_rules! symbol {
                ($name:literal, $ty:ty) => {
                    *library
                        .get::<$ty>(concat!($name, "\0").as_bytes())
                        .map_err(|error| ModelError::external("LightGBM C API 符号", error))?
                };
            }
            Ok(Arc::new(Self {
                dataset_create: symbol!("LGBM_DatasetCreateFromMat", DatasetCreate),
                dataset_set_field: symbol!("LGBM_DatasetSetField", DatasetSetField),
                dataset_free: symbol!("LGBM_DatasetFree", Free),
                booster_create: symbol!("LGBM_BoosterCreate", BoosterCreate),
                booster_update: symbol!("LGBM_BoosterUpdateOneIter", BoosterUpdate),
                booster_free: symbol!("LGBM_BoosterFree", Free),
                predict: symbol!("LGBM_BoosterPredictForMat", Predict),
                save_string: symbol!("LGBM_BoosterSaveModelToString", SaveString),
                load_string: symbol!("LGBM_BoosterLoadModelFromString", LoadString),
                get_num_feature: symbol!("LGBM_BoosterGetNumFeature", GetNumFeature),
                get_num_classes: symbol!("LGBM_BoosterGetNumClasses", GetNumFeature),
                last_error: symbol!("LGBM_GetLastError", LastError),
                _library: library,
            }))
        }
    }

    pub fn from_env() -> Result<Arc<Self>> {
        let path = std::env::var_os("PM_LIGHTGBM_LIBRARY").ok_or_else(|| {
            ModelError::Invalid("请设置 PM_LIGHTGBM_LIBRARY 为官方 LightGBM 动态库路径".into())
        })?;
        Self::load(Path::new(&path))
    }

    fn check(&self, code: c_int) -> Result<()> {
        if code == 0 {
            return Ok(());
        }
        // SAFETY: LightGBM 错误字符串在当前线程内立即复制，避免下一次 API 调用失效。
        let message = unsafe { CStr::from_ptr((self.last_error)()) }
            .to_string_lossy()
            .into_owned();
        Err(ModelError::Native(message))
    }

    pub fn load_model(self: &Arc<Self>, text: &str) -> Result<Booster> {
        let text =
            CString::new(text).map_err(|error| ModelError::external("模型文本含 NUL", error))?;
        let mut iterations = 0;
        let mut handle = ptr::null_mut();
        // SAFETY: 有效的 NUL 结尾字符串和输出指针，handle 由 Booster 接管。
        self.check(unsafe { (self.load_string)(text.as_ptr(), &mut iterations, &mut handle) })?;
        Ok(Booster {
            api: self.clone(),
            handle,
            dataset: None,
        })
    }

    pub fn train(
        self: &Arc<Self>,
        features: &Array2<f64>,
        target: &[f64],
        config: &TrainingParams,
    ) -> Result<Booster> {
        config.validate()?;
        ensure(
            features.nrows() > 0 && features.ncols() > 0 && features.nrows() == target.len(),
            "训练矩阵与标签维度不匹配",
        )?;
        ensure(
            features.iter().all(|value| value.is_finite())
                && target
                    .iter()
                    .all(|value| value.is_finite() && (*value as f32).is_finite()),
            "训练矩阵和标签必须有限",
        )?;
        let rows = dimension(features.nrows())?;
        let columns = dimension(features.ncols())?;
        let features = features.as_standard_layout();
        let labels: Vec<f32> = target.iter().map(|value| *value as f32).collect();
        let params = CString::new(config.parameters()?)
            .map_err(|e| ModelError::external("LightGBM 参数含 NUL", e))?;
        let mut dataset_handle = ptr::null_mut();
        // SAFETY: 连续的行优先 f64 矩阵；C API 在调用中复制数据，输出由 Dataset 管理。
        self.check(unsafe {
            (self.dataset_create)(
                features.as_ptr().cast(),
                1,
                rows,
                columns,
                1,
                params.as_ptr(),
                ptr::null_mut(),
                &mut dataset_handle,
            )
        })?;
        let dataset = Dataset {
            api: self.clone(),
            handle: dataset_handle,
        };
        // SAFETY: label 字段约定为 f32，labels 长度与数据集行数一致。
        self.check(unsafe {
            (self.dataset_set_field)(
                dataset.handle,
                c"label".as_ptr(),
                labels.as_ptr().cast(),
                rows,
                0,
            )
        })?;
        let mut handle = ptr::null_mut();
        // SAFETY: 数据集保持存活直到 Booster 被释放。
        self.check(unsafe { (self.booster_create)(dataset.handle, params.as_ptr(), &mut handle) })?;
        let booster = Booster {
            api: self.clone(),
            handle,
            dataset: Some(dataset),
        };
        for _ in 0..config.n_estimators {
            let mut finished = 0;
            // SAFETY: 独占创建中的 handle，没有跨线程或并发使用。
            self.check(unsafe { (self.booster_update)(booster.handle, &mut finished) })?;
            if finished != 0 {
                break;
            }
        }
        Ok(booster)
    }
}

struct Dataset {
    api: Arc<LightGbm>,
    handle: Handle,
}
impl Drop for Dataset {
    fn drop(&mut self) {
        // SAFETY: 唯一拥有的有效 handle，原生库仍存活。Drop 不能恢复释放错误。
        unsafe {
            (self.api.dataset_free)(self.handle);
        }
    }
}

pub struct Booster {
    api: Arc<LightGbm>,
    handle: Handle,
    // 训练模型在释放 Booster 后再释放其 Dataset；加载模型没有训练 Dataset。
    dataset: Option<Dataset>,
}

impl Drop for Booster {
    fn drop(&mut self) {
        // SAFETY: 唯一拥有的有效 handle，数据集和库此时仍然存活。
        unsafe {
            (self.api.booster_free)(self.handle);
        }
        self.dataset.take();
    }
}

impl Booster {
    pub fn num_features(&self) -> Result<usize> {
        let mut count = 0;
        // SAFETY: 有效 handle 和输出指针。
        self.api
            .check(unsafe { (self.api.get_num_feature)(self.handle, &mut count) })?;
        usize::try_from(count).map_err(|error| ModelError::external("模型特征数", error))
    }

    pub fn predict(&self, features: &Array2<f64>) -> Result<Vec<f64>> {
        let mut classes = 0;
        // SAFETY: 先确认每行只有一个输出，防止外部多分类模型写出超出回归缓冲区。
        self.api
            .check(unsafe { (self.api.get_num_classes)(self.handle, &mut classes) })?;
        ensure(classes == 1, "RV 仅支持单输出回归模型")?;
        ensure(
            features.ncols() == self.num_features()?,
            "预测特征数与原生模型不一致",
        )?;
        if features.nrows() == 0 {
            return Ok(Vec::new());
        }
        let rows = dimension(features.nrows())?;
        let columns = dimension(features.ncols())?;
        let features = features.as_standard_layout();
        let mut predictions = vec![0.0; features.nrows()];
        let mut length = 0;
        // SAFETY: 仅回归模型输出，一行一个预测；库检查模型类型后的输出长度。
        self.api.check(unsafe {
            (self.api.predict)(
                self.handle,
                features.as_ptr().cast(),
                1,
                rows,
                columns,
                1,
                0,
                0,
                -1,
                c"num_threads=1".as_ptr(),
                &mut length,
                predictions.as_mut_ptr(),
            )
        })?;
        ensure(length == i64::from(rows), "LightGBM 回归输出长度错误")?;
        Ok(predictions)
    }

    pub fn to_model_string(&self) -> Result<String> {
        let mut buffer = vec![0_u8; 1 << 20];
        loop {
            let mut length = 0;
            // SAFETY: 缓冲区大小与 C API 传入长度一致，库报告需要的 NUL 结尾总长度。
            self.api.check(unsafe {
                (self.api.save_string)(
                    self.handle,
                    0,
                    -1,
                    0,
                    buffer.len() as i64,
                    &mut length,
                    buffer.as_mut_ptr().cast(),
                )
            })?;
            let required = usize::try_from(length)
                .map_err(|error| ModelError::external("模型文本长度", error))?;
            if required > buffer.len() {
                buffer.resize(required, 0);
                continue;
            }
            ensure(
                required > 0 && buffer[required - 1] == 0,
                "LightGBM 文本缺少 NUL 结尾",
            )?;
            return String::from_utf8(buffer[..required - 1].to_vec())
                .map_err(|error| ModelError::external("LightGBM 模型 UTF-8", error));
        }
    }
}

fn dimension(value: usize) -> Result<i32> {
    i32::try_from(value).map_err(|error| ModelError::external("LightGBM 矩阵维度超出 i32", error))
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(default)]
pub struct TrainingParams {
    pub n_estimators: usize,
    pub learning_rate: f64,
    pub num_leaves: usize,
    pub min_child_samples: usize,
    pub subsample: f64,
    pub colsample_bytree: f64,
    pub random_state: i32,
    pub n_jobs: i32,
    pub verbosity: i32,
    #[serde(flatten)]
    pub extra: std::collections::BTreeMap<String, serde_json::Value>,
}

impl Default for TrainingParams {
    fn default() -> Self {
        Self {
            n_estimators: 300,
            learning_rate: 0.03,
            num_leaves: 31,
            min_child_samples: 100,
            subsample: 0.8,
            colsample_bytree: 0.8,
            random_state: 42,
            n_jobs: -1,
            verbosity: -1,
            extra: Default::default(),
        }
    }
}

impl TrainingParams {
    pub fn validate(&self) -> Result<()> {
        ensure(
            self.n_estimators > 0 && self.num_leaves >= 2 && self.min_child_samples > 0,
            "LightGBM 轮数/叶子数/最小样本数无效",
        )?;
        ensure(
            self.learning_rate.is_finite()
                && self.learning_rate > 0.0
                && self.subsample > 0.0
                && self.subsample <= 1.0
                && self.colsample_bytree > 0.0
                && self.colsample_bytree <= 1.0,
            "LightGBM 学习率或采样比例无效",
        )?;
        Ok(())
    }

    fn parameters(&self) -> Result<String> {
        // sklearn 默认 subsample_freq=0；保留该语义，不开启新 bagging 行为。
        let cpus = std::thread::available_parallelism().map_or(1, |n| n.get()) as i64;
        let threads = if self.n_jobs < 0 {
            (cpus + 1 + i64::from(self.n_jobs)).max(1)
        } else {
            i64::from(self.n_jobs)
        };
        let base = format!(
            "objective=quantile alpha=0.5 learning_rate={} num_leaves={} min_data_in_leaf={} bagging_fraction={} bagging_freq=0 feature_fraction={} seed={} num_threads={} verbosity={}",
            self.learning_rate,
            self.num_leaves,
            self.min_child_samples,
            self.subsample,
            self.colsample_bytree,
            self.random_state,
            threads,
            self.verbosity
        );
        let mut params: std::collections::BTreeMap<String, String> = base
            .split_whitespace()
            .map(|s| {
                let (k, v) = s.split_once('=').unwrap();
                (k.into(), v.into())
            })
            .collect();
        for (name, value) in &self.extra {
            // Python 训练入口最后强制 quantile/.5，不允许外部字典改变目标。
            if matches!(name.as_str(), "objective" | "alpha") {
                continue;
            }
            ensure(
                name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'),
                "LightGBM 参数名无效",
            )?;
            let key = match name.as_str() {
                "subsample_freq" => "bagging_freq",
                "reg_alpha" => "lambda_l1",
                "reg_lambda" => "lambda_l2",
                "min_child_weight" => "min_sum_hessian_in_leaf",
                _ => name,
            };
            let value = parameter_value(value)?;
            if let Some(value) = value {
                params.insert(key.into(), value);
            }
        }
        Ok(params
            .into_iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" "))
    }
}

fn parameter_value(value: &serde_json::Value) -> Result<Option<String>> {
    let text = match value {
        serde_json::Value::Null => return Ok(None),
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => value.to_string(),
        serde_json::Value::Array(values) => values
            .iter()
            .map(parameter_value)
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(","),
        _ => return Err(ModelError::Invalid("LightGBM 参数不支持嵌套对象".into())),
    };
    ensure(
        !text
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b == 0 || b == b'='),
        "LightGBM 参数值含分隔符",
    )?;
    Ok(Some(text))
}
