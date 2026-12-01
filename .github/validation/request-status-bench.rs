    #[tokio::test]
    async fn review_short_generation_bench() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Instant;
        let mode = std::env::var("JOURNAL_BENCH").unwrap();
        let mut h = Harness::new(2, false, Duration::from_secs(2));
        if mode == "off" {
            h.service.request_status_key = None;
        }
        let stop = Arc::new(AtomicBool::new(false));
        let reader = (mode == "paging").then(|| {
            let core = h.service.core.clone();
            let stop = Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut cursor = None;
                let mut calls = 0u64;
                while !stop.load(Ordering::Relaxed) {
                    cursor = core.request_status(api::GetRequestStatusRequest {
                        after: cursor.take(), ..Default::default()
                    }).unwrap().next_cursor;
                    calls += 1;
                    std::thread::yield_now();
                }
                calls
            })
        });
        let mut ns = Vec::new();
        let mut start = Instant::now();
        for i in 0..6500 {
            if i == 500 { start = Instant::now(); }
            let t = Instant::now();
            let id = format!("short-{i}");
            let mut stream = h.service.generate(Request::new(ids_request(&[1], Some(&id))))
                .await.unwrap().into_inner();
            let intake = h.next_generation().await;
            assert!(intake.admission.try_accept());
            intake.sink.try_send(ResponseItem::Done(chunk(&intake.rid, "", 1, true))).unwrap();
            assert!(stream.next().await.unwrap().is_ok());
            assert!(stream.next().await.is_none());
            if i >= 500 { ns.push(t.elapsed().as_nanos() as u64); }
        }
        let elapsed = start.elapsed().as_secs_f64();
        stop.store(true, Ordering::Relaxed);
        let pages = reader.map_or(0, |t| t.join().unwrap());
        ns.sort_unstable();
        println!("SHORT_RESULT {} {:.0} {:.2} {}", mode, ns.len() as f64 / elapsed,
                 ns[(ns.len()*99).div_ceil(100)-1] as f64 / 1000.0, pages);
    }
