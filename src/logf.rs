//! Append-only JSON-lines logs in the data directory, rotated by size: `name` → `name.1` → … → `name.<keep>`,
//! the oldest dropped. A failure to write a log line is never fatal (disk full must not kill the server: only the
//! index persistence is fatal).
use serde_json::Value;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub struct Logs {
    dir: PathBuf,
    max_bytes: u64,
    keep: u32,
    lock: Mutex<()>,
}

impl Logs {
    pub fn new(dir: &Path, max_bytes: u64, keep: u32) -> Self {
        Logs { dir: dir.to_path_buf(), max_bytes: max_bytes.max(4096), keep: keep.max(1), lock: Mutex::new(()) }
    }

    pub fn append(&self, file: &str, v: &Value) {
        let _g = self.lock.lock().unwrap_or_else(|e| e.into_inner());
        let p = self.dir.join(file);
        if fs::metadata(&p).map(|m| m.len() >= self.max_bytes).unwrap_or(false) {
            self.rotate(file);
        }
        if let Ok(mut f) = OpenOptions::new().create(true).append(true).open(&p) {
            let _ = writeln!(f, "{v}");
        }
    }

    fn rotate(&self, file: &str) {
        let name = |k: u32| if k == 0 { self.dir.join(file) } else { self.dir.join(format!("{file}.{k}")) };
        let _ = fs::remove_file(name(self.keep));
        for k in (0..self.keep).rev() {
            let _ = fs::rename(name(k), name(k + 1));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rotates_and_keeps_n() {
        let d = std::env::temp_dir().join(format!("gl-logf-{}", std::process::id()));
        let _ = fs::create_dir_all(&d);
        let l = Logs::new(&d, 4096, 2);
        let line = serde_json::json!({"x": "a".repeat(1000)});
        for _ in 0..20 {
            l.append("t.jsonl", &line);
        }
        assert!(d.join("t.jsonl").exists() && d.join("t.jsonl.1").exists() && d.join("t.jsonl.2").exists());
        assert!(!d.join("t.jsonl.3").exists());
        assert!(fs::metadata(d.join("t.jsonl")).unwrap().len() < 4096 + 1100);
        for f in ["t.jsonl", "t.jsonl.1", "t.jsonl.2"] {
            let _ = fs::remove_file(d.join(f));
        }
        let _ = fs::remove_dir(&d);
    }
}
