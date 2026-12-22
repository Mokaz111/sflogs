use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Default)]
pub struct Metrics {
    pub ingest_rows: AtomicU64,
    pub ingest_bytes: AtomicU64,
    pub ingest_rejected: AtomicU64,
    pub query_count: AtomicU64,
    pub query_nanos: AtomicU64,
}

impl Metrics {
    pub fn render(&self, overview: &sf_storage::Overview) -> String {
        let mut out = String::new();
        let line = |out: &mut String, name: &str, value: u64| {
            out.push_str(&format!("# TYPE {name} counter\n{name} {value}\n"));
        };
        line(
            &mut out,
            "sf_ingest_rows_total",
            self.ingest_rows.load(Ordering::Relaxed),
        );
        line(
            &mut out,
            "sf_ingest_bytes_total",
            self.ingest_bytes.load(Ordering::Relaxed),
        );
        line(
            &mut out,
            "sf_ingest_rejected_total",
            self.ingest_rejected.load(Ordering::Relaxed),
        );
        line(
            &mut out,
            "sf_query_duration_seconds_count",
            self.query_count.load(Ordering::Relaxed),
        );
        out.push_str(&format!(
            "# TYPE sf_query_duration_seconds_sum counter\nsf_query_duration_seconds_sum {:.6}\n",
            self.query_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0
        ));
        out.push_str(&format!(
            "# TYPE sf_storage_parts gauge\nsf_storage_parts{{tier=\"mem\"}} {}\nsf_storage_parts{{tier=\"small\"}} {}\nsf_storage_parts{{tier=\"big\"}} {}\n",
            overview.memory_parts, overview.small_parts, overview.big_parts
        ));
        out.push_str(&format!(
            "# TYPE sf_storage_raw_bytes gauge\nsf_storage_raw_bytes {}\n",
            overview.raw_bytes
        ));
        out.push_str(&format!(
            "# TYPE sf_storage_disk_bytes gauge\nsf_storage_disk_bytes {}\n",
            overview.disk_bytes
        ));
        out.push_str(&format!(
            "# TYPE sf_memory_budget_used_bytes gauge\nsf_memory_budget_used_bytes{{pool=\"ingest\"}} {}\n",
            overview.ingest_memory
        ));
        out.push_str(&format!(
            "# TYPE sf_indexdb_streams_total gauge\nsf_indexdb_streams_total {}\n",
            overview.streams
        ));
        out.push_str(&format!(
            "# TYPE sf_tenants gauge\nsf_tenants {}\n",
            overview.tenants
        ));
        out
    }
}
