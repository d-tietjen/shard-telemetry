//! Small local contract checks. No dataset, remote credentials or scored trials.
use super::*;
use std::time::{SystemTime, UNIX_EPOCH};

fn schema() -> Result<Layout> {
    let mut ddl = String::from(
        "UserID BIGINT NOT NULL,\nAdvEngineID SMALLINT NOT NULL,\nResolutionWidth SMALLINT NOT NULL,\n",
    );
    for index in 3..104 {
        match index {
            3 => ddl.push_str("SearchPhrase TEXT NOT NULL,\n"),
            4 => ddl.push_str("ClientIP INTEGER NOT NULL,\n"),
            5 => ddl.push_str("EventTime TIMESTAMP NOT NULL,\n"),
            _ => ddl.push_str(&format!("field_{index} INTEGER NOT NULL,\n")),
        }
    }
    ddl.push_str("tail TEXT NOT NULL,\n");
    Layout::parse(&ddl)
}

fn sample() -> Vec<Value> {
    let mut row = (0..105).map(|n| json!(n)).collect::<Vec<_>>();
    row[0] = json!(i64::MIN);
    row[1] = json!(i16::MIN);
    row[2] = json!(i16::MAX);
    row[3] = json!("phrase");
    row[5] = json!(1_374_000_123_000_000_000_i64);
    row[104] = json!("two\nlines ✓");
    row
}

#[test]
fn rejects_type_drift_and_misaligned_pairs() -> Result<()> {
    let layout = schema()?;
    assert!(Layout::pinned("different schema").is_err());
    for value in [
        json!(null),
        json!(32768),
        json!(-32769),
        json!(1.0),
        json!("1"),
    ] {
        let mut row = sample();
        row[1] = value;
        assert!(layout.split(0, row).is_err());
    }
    let [left, _] = layout.split(0, sample())?;
    let [_, right] = layout.split(1, sample())?;
    assert!(layout.join(0, left, right).is_err());
    Ok(())
}

struct TestRoot(PathBuf);

impl Drop for TestRoot {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.0).expect("remove exclusively created fixture");
    }
}

#[test]
fn fresh_reader_checks_duplicates_and_rejects_half_published_batch() -> Result<()> {
    let layout = schema()?;
    let path = env::temp_dir().join(format!(
        "hits-{}-{}",
        std::process::id(),
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
    ));
    std::fs::create_dir(&path)?;
    let root = TestRoot(path);
    let open = |profile, name: &str| -> Result<Runtime> {
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(root.0.join(name), Duration::from_secs(3600))
                .with_memory_profile(profile, 256 << 20);
        config.store.object_store_directory = Some(root.0.join("objects"));
        let db = Runtime::open(config)?;
        db.mark_ready()?;
        Ok(db)
    };
    let writer = open(Profile::Writer, "writer")?;
    let row = serde_json::to_string(&sample())?;
    let data = format!("{row}\n{row}\n");
    load(&writer, "test", &layout, data.as_bytes(), 2)?;
    drop(writer);
    {
        let db = open(Profile::Reader, "reader")?;
        let pair = snapshots(&db, "test", &layout, 2)?;
        assert_eq!(queries::execute(&pair[0], 1)?, vec![vec![json!(2)]]);
        for number in [5, 6] {
            assert_eq!(queries::execute(&pair[0], number)?, vec![vec![json!(1)]]);
        }
        let totals = queries::execute(&pair[0], 30)?;
        assert_eq!(totals[0].len(), 90);
        assert_eq!(totals[0][89], json!(2 * (32767 + 89)));
        assert_eq!(
            queries::execute(&pair[0], 36)?,
            vec![vec![json!(4), json!(3), json!(2), json!(1), json!(2)]]
        );
        assert_eq!(
            queries::execute(&pair[0], 3)?,
            vec![vec![json!(-65536), json!(2), json!(32767.0)]]
        );
        let mut output = Vec::new();
        readback(&pair, &layout, &mut output)?;
        let rows = String::from_utf8(output)?
            .lines()
            .map(serde_json::from_str::<(u64, Vec<Cell>)>)
            .collect::<std::result::Result<Vec<_>, _>>()?;
        assert_eq!(rows.len(), 2);
        for (i, (ordinal, cells)) in rows.iter().enumerate() {
            assert_eq!(*ordinal, i as u64);
            assert_eq!(cells.len(), 105);
            assert_eq!(cells[0], Cell::Int64(i64::MIN));
            assert_eq!(cells[104], Cell::String("two\nlines ✓".into()));
        }
        assert_eq!(rows[0].1, rows[1].1);
    }
    let partial = open(Profile::Writer, "partial")?;
    for schema in &layout.tables {
        partial.create_projection("other", schema)?;
    }
    let [left, _] = layout.split(0, sample())?;
    partial.append_projection(
        "other",
        "hits",
        0,
        &ProjectionBatch {
            columns: layout.tables[0]
                .columns
                .iter()
                .map(|c| c.name.clone())
                .collect(),
            rows: vec![left],
        },
    )?;
    partial.drain()?;
    drop(partial);
    let db = open(Profile::Reader, "incomplete")?;
    assert!(snapshots(&db, "other", &layout, 1).is_err());
    Ok(())
}
