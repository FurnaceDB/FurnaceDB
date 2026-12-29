use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn listener_dispatches_configured_callbacks() {
    let count = Arc::new(AtomicUsize::new(0));
    let c2 = count.clone();
    let listener = EventListener {
        on_flush_end: Some(Arc::new(move |info: &FlushInfo| {
            if info.file_num == 7 && info.num_entries == 3 {
                c2.fetch_add(1, Ordering::SeqCst);
            }
        })),
        ..EventListener::default()
    };
    listener.flush_end(&FlushInfo {
        file_num: 7,
        num_entries: 3,
        size_bytes: 10,
    });
    assert_eq!(count.load(Ordering::SeqCst), 1);
    // Unset hooks are no-ops.
    listener.flush_begin(&FlushInfo::default());
    listener.manifest_created(1);
}
