use std::path::PathBuf;
use sysinfo::{Disks, ProcessRefreshKind, ProcessesToUpdate, System};

#[derive(Default)]
pub struct ResourceSampler {
    system: System,
    disks: Disks,
    initialized: bool,
}
impl ResourceSampler {
    /// 只从后台阻塞任务调用；不刷新命令行、环境变量等敏感进程属性。
    pub fn sample(&mut self, log_dir: Option<&PathBuf>) -> serde_json::Value {
        let pid = sysinfo::Pid::from_u32(std::process::id());
        self.system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing()
                .with_cpu()
                .with_memory()
                .with_disk_usage(),
        );
        self.system.refresh_memory();
        self.disks.refresh(true);
        let process = self.system.process(pid).map(|p| serde_json::json!({
            "rss_bytes":p.memory(),"virtual_memory_bytes":p.virtual_memory(),
            "cpu_percent":self.initialized.then(||p.cpu_usage()),
            "read_bytes":p.disk_usage().total_read_bytes,"written_bytes":p.disk_usage().total_written_bytes}));
        let disk = log_dir.and_then(|path| std::fs::canonicalize(path).ok()).and_then(|path|
            self.disks.list().iter().filter(|d| path.starts_with(d.mount_point()))
                .max_by_key(|d|d.mount_point().as_os_str().len())
                .map(|d|serde_json::json!({"available_bytes":d.available_space(),"total_bytes":d.total_space()})));
        self.initialized = true;
        serde_json::json!({"sampled_at_ns":pm_market_data::time::now_ns(),"process":process,
            "system_available_memory_bytes":self.system.available_memory(),"log_disk":disk})
    }
}
