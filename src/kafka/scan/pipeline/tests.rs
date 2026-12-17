use std::sync::Mutex;
use std::thread::{self, ThreadId};

use async_trait::async_trait;
use krafka::Headers;
use tracing::{Instrument, Level};

use super::*;
use crate::kafka::scan::cursor::CursorDirection;
use crate::kafka::scan::query::RecordOrder;
use crate::testing::{LogCapture, framed};

/// Records the thread each decode runs on and logs from it.
#[derive(Clone, Default)]
struct Probe(Arc<Mutex<Vec<ThreadId>>>);

#[async_trait]
impl PayloadCodec for Probe {
    async fn resolve(&self, _: &[PayloadSlot]) -> Box<dyn ResolvedCodec> {
        Box::new(self.clone())
    }
}

impl ResolvedCodec for Probe {
    fn decode(&self, _: &mut [PayloadSlot]) {
        self.0.lock().unwrap().push(thread::current().id());
        tracing::warn!("probed");
    }
}

#[tokio::test]
async fn payloads_decode_off_the_runtime_thread_under_the_callers_span() {
    let logs = LogCapture::at(Level::INFO);

    for filter in [CompiledFilter::contains("ord").unwrap(), None] {
        let probe = Probe::default();
        let pipeline = RecordPipeline::new(Some(Arc::new(probe.clone())), filter, None, None);
        let raw = RawRecord {
            partition: 0,
            offset: 0,
            timestamp: 0,
            key: None,
            value: Some(framed(7, "{}")),
            headers: Headers::new(),
        };
        let mut batch = RecordBatch::new(1, RecordOrder::Newest, CursorDirection::Forward);

        async {
            pipeline
                .admit(&mut batch, vec![(raw.sort_key(), raw)])
                .await;
            pipeline.render(batch.into_sorted(), "orders").await;
        }
        .instrument(tracing::info_span!("http.request", path = "/records"))
        .await;

        let threads = probe.0.lock().unwrap();
        assert_eq!(
            threads.len(),
            1,
            "a filter decodes on admit, a page on render"
        );
        assert_ne!(threads[0], thread::current().id());
    }

    assert_eq!(logs.count(r#"http.request{path="/records"}: "#), 2);
}

fn verbatim(value: Option<&'static [u8]>) -> bool {
    DecodedRecord {
        raw: RawRecord {
            partition: 0,
            offset: 0,
            timestamp: 0,
            key: None,
            value: None,
            headers: Headers::from_iter([("trace", value.map(Bytes::from_static))]),
        },
        key: None,
        value: None,
        masked: false,
    }
    .into_record("orders")
    .verbatim
}

#[test]
fn a_record_is_verbatim_only_while_every_header_is_text() {
    assert!(verbatim(Some(b"abc")));
    assert!(!verbatim(None), "a null value would come back empty");
    assert!(!verbatim(Some(&[0xff])));
}
