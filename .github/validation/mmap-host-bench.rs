    #[test]
    fn measure_populated_local_media_ingress() {
        use std::hint::black_box;
        use std::io::{Seek, SeekFrom};
        use std::time::Instant;
        for mib in [8usize, 16, 32, 64] {
            let len = mib << 20;
            let mut file = File::from(memfd_create("media-ingress", MemfdFlags::ALLOW_SEALING).unwrap());
            let block = vec![0x5bu8; 1 << 20];
            let start = Instant::now();
            for _ in 0..mib { file.write_all(&block).unwrap(); }
            fcntl_add_seals(&file, IMMUTABLE_SEALS).unwrap();
            let publish_ms = start.elapsed().as_secs_f64()*1000.;
            let policy = MediaPolicy { max_file_bytes: len as u64, ..Default::default() };
            let actual = map_if_immutable(&file, &policy, &ByteBudget::new(len as u64), MIN_MAPPED_BYTES, MappedFile::populate).unwrap();
            assert_eq!(actual.is_some(), mib >= 32);
            drop(actual);
            let mut ratios = Vec::new();
            let mut measured_maps = 0;
            for pair in 0..14 {
                let mut us = [0.0; 2];
                for map in if pair % 2 == 0 { [false, true] } else { [true, false] } {
                    file.seek(SeekFrom::Start(0)).unwrap();
                    let budget = ByteBudget::new(len as u64);
                    let start = Instant::now();
                    let bytes = if map {
                        // Relax only the minimum in this comparison, including for 8/16 MiB.
                        let bytes = map_if_immutable(&file, &policy, &budget, 1, MappedFile::populate)
                            .unwrap().expect("Kernel must successfully populate each measured map");
                        if pair >= 2 { measured_maps += 1; }
                        bytes
                    } else {
                        Bytes::from(read_local_file_budgeted(file.try_clone().unwrap(), &budget, &policy).unwrap())
                    };
                    assert_eq!(black_box(bytes.len()), len);
                    assert_eq!(black_box(bytes[len-1]), 0x5b);
                    us[usize::from(map)] = start.elapsed().as_secs_f64()*1e6;
                }
                if pair >= 2 { ratios.push(us[0]/us[1]); }
            }
            ratios.sort_by(f64::total_cmp);
            println!("INGRESS_RESULT mib={mib} real_maps={measured_maps} publish_ms={publish_ms:.2} median_read_over_map={:.2}",
                     (ratios[5]+ratios[6])/2.);
        }
    }
