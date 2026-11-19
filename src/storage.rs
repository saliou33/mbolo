//! Durable storage for one node: an append-only write-ahead log plus a
//! snapshot file.
//!
//! WAL record: `[len: u32 LE][crc32: u32 LE][bincode(Record)]`. A crash in the
//! middle of an append leaves a torn tail; recovery stops at the first record
//! whose length or checksum does not check out and truncates the file there.
//! That is safe because nothing in a batch is acknowledged (no message is
//! sent) until the whole batch has been fsynced.
//!
//! Snapshots: write `snapshot.tmp`, fsync, rename over `snapshot.bin`, fsync
//! the directory; then rewrite the WAL (hard state + entries after the
//! snapshot) the same way. A crash between the two steps leaves a new
//! snapshot and an old WAL, which recovery handles by skipping covered entries.

use crate::raft::{Entry, HardState, Index, Persist, SnapshotMeta};
use serde::{Deserialize, Serialize};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::path::{Path, PathBuf};

#[derive(Serialize, Deserialize)]
enum Record {
    HardState(HardState),
    Truncate { from: Index },
    Append(Vec<Entry>),
}

#[derive(Default, Debug)]
pub struct Recovered {
    pub hs: HardState,
    pub snapshot: Option<(SnapshotMeta, Vec<u8>)>,
    pub entries: Vec<Entry>,
}

pub struct Wal {
    dir: PathBuf,
    file: BufWriter<File>,
    hs: HardState,
    snap: SnapshotMeta,
    log: Vec<Entry>, // mirror of entries after the snapshot, for WAL rewrites
    pub fsyncs: u64,
    /// Skip fsync (benchmark comparison only; unsafe).
    pub no_sync: bool,
}

fn encode(r: &Record) -> Vec<u8> {
    let payload = bincode::serialize(r).unwrap();
    let mut buf = Vec::with_capacity(payload.len() + 8);
    buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    buf.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    buf.extend_from_slice(&payload);
    buf
}

fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn write_atomic(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
    let tmp = dir.join(format!("{name}.tmp"));
    {
        let mut f = File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(name))?;
    sync_dir(dir)
}

impl Wal {
    pub fn open(dir: &Path) -> io::Result<(Wal, Recovered)> {
        fs::create_dir_all(dir)?;
        let mut rec = Recovered::default();
        let snap_path = dir.join("snapshot.bin");
        if snap_path.exists() {
            let bytes = fs::read(&snap_path)?;
            if bytes.len() >= 4 {
                let (crc, body) = bytes.split_at(4);
                if u32::from_le_bytes(crc.try_into().unwrap()) == crc32fast::hash(body) {
                    rec.snapshot = Some(bincode::deserialize(body).map_err(io::Error::other)?);
                }
            }
        }
        let si = rec.snapshot.as_ref().map(|s| s.0.index).unwrap_or(0);
        let wal_path = dir.join("wal.log");
        let mut bytes = Vec::new();
        if wal_path.exists() {
            File::open(&wal_path)?.read_to_end(&mut bytes)?;
        }
        let mut pos = 0usize;
        let mut log: Vec<Entry> = Vec::new();
        while pos + 8 <= bytes.len() {
            let len = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap()) as usize;
            let crc = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap());
            if pos + 8 + len > bytes.len() {
                break; // torn tail
            }
            let payload = &bytes[pos + 8..pos + 8 + len];
            if crc32fast::hash(payload) != crc {
                break;
            }
            let Ok(r) = bincode::deserialize::<Record>(payload) else {
                break;
            };
            match r {
                Record::HardState(h) => rec.hs = h,
                Record::Truncate { from } => log.retain(|e| e.index < from),
                Record::Append(es) => {
                    if let Some(f) = es.first() {
                        log.retain(|e| e.index < f.index);
                    }
                    log.extend(es);
                }
            }
            pos += 8 + len;
        }
        if pos < bytes.len() {
            // Drop the torn tail so new records follow valid ones.
            let f = OpenOptions::new().write(true).open(&wal_path)?;
            f.set_len(pos as u64)?;
            f.sync_all()?;
        }
        // Keep the contiguous run right after the snapshot.
        log.retain(|e| e.index > si);
        let mut expect = si + 1;
        let mut contiguous = Vec::new();
        for e in log {
            if e.index != expect {
                break;
            }
            expect += 1;
            contiguous.push(e);
        }
        rec.entries = contiguous;
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&wal_path)?;
        let wal = Wal {
            dir: dir.to_path_buf(),
            file: BufWriter::with_capacity(1 << 20, file),
            hs: rec.hs,
            snap: rec.snapshot.as_ref().map(|s| s.0).unwrap_or_default(),
            log: rec.entries.clone(),
            fsyncs: 0,
            no_sync: false,
        };
        Ok((wal, rec))
    }

    /// Make a batch of actions durable with a single fsync (group commit).
    pub fn persist(&mut self, actions: &[Persist]) -> io::Result<()> {
        if actions.is_empty() {
            return Ok(());
        }
        let mut dirty = false;
        for a in actions {
            match a {
                Persist::HardState(h) => {
                    self.hs = *h;
                    self.file.write_all(&encode(&Record::HardState(*h)))?;
                    dirty = true;
                }
                Persist::Truncate { from } => {
                    self.log.retain(|e| e.index < *from);
                    self.file
                        .write_all(&encode(&Record::Truncate { from: *from }))?;
                    dirty = true;
                }
                Persist::Append(es) => {
                    self.log.extend(es.iter().cloned());
                    self.file.write_all(&encode(&Record::Append(es.clone())))?;
                    dirty = true;
                }
                Persist::Snapshot { meta, data } => {
                    if dirty {
                        self.sync()?;
                        dirty = false;
                    }
                    self.install_snapshot(*meta, data)?;
                }
            }
        }
        if dirty {
            self.sync()?;
        }
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        self.file.flush()?;
        if !self.no_sync {
            self.file.get_ref().sync_data()?;
        }
        self.fsyncs += 1;
        Ok(())
    }

    fn install_snapshot(&mut self, meta: SnapshotMeta, data: &[u8]) -> io::Result<()> {
        let body = bincode::serialize(&(meta, data.to_vec())).map_err(io::Error::other)?;
        let mut bytes = crc32fast::hash(&body).to_le_bytes().to_vec();
        bytes.extend_from_slice(&body);
        write_atomic(&self.dir, "snapshot.bin", &bytes)?;
        self.snap = meta;
        self.log.retain(|e| e.index > meta.index);
        // Rewrite the WAL without the covered prefix.
        let mut w = encode(&Record::HardState(self.hs));
        if !self.log.is_empty() {
            w.extend(encode(&Record::Append(self.log.clone())));
        }
        self.file.flush()?;
        write_atomic(&self.dir, "wal.log", &w)?;
        let file = OpenOptions::new()
            .append(true)
            .open(self.dir.join("wal.log"))?;
        self.file = BufWriter::with_capacity(1 << 20, file);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("mbooloo-test-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&d);
        d
    }

    fn e(i: Index, t: u64) -> Entry {
        Entry::new(i, t, vec![i as u8; 10])
    }

    #[test]
    fn recovers_log_and_hard_state() {
        let d = tmpdir("recover");
        {
            let (mut w, _) = Wal::open(&d).unwrap();
            w.persist(&[
                Persist::HardState(HardState {
                    term: 3,
                    voted_for: Some(2),
                }),
                Persist::Append(vec![e(1, 1), e(2, 1), e(3, 2)]),
            ])
            .unwrap();
            w.persist(&[
                Persist::Truncate { from: 3 },
                Persist::Append(vec![e(3, 3)]),
            ])
            .unwrap();
        }
        let (_, r) = Wal::open(&d).unwrap();
        assert_eq!(
            r.hs,
            HardState {
                term: 3,
                voted_for: Some(2)
            }
        );
        assert_eq!(
            r.entries
                .iter()
                .map(|x| (x.index, x.term))
                .collect::<Vec<_>>(),
            vec![(1, 1), (2, 1), (3, 3)]
        );
    }

    #[test]
    fn torn_tail_is_discarded() {
        let d = tmpdir("torn");
        {
            let (mut w, _) = Wal::open(&d).unwrap();
            w.persist(&[Persist::Append(vec![e(1, 1)])]).unwrap();
            w.persist(&[Persist::Append(vec![e(2, 1)])]).unwrap();
        }
        // Chop the last record in half, as a crash during write would.
        let p = d.join("wal.log");
        let len = fs::metadata(&p).unwrap().len();
        OpenOptions::new()
            .write(true)
            .open(&p)
            .unwrap()
            .set_len(len - 7)
            .unwrap();
        let (mut w, r) = Wal::open(&d).unwrap();
        assert_eq!(r.entries.len(), 1);
        // New appends after recovery are readable.
        w.persist(&[Persist::Append(vec![e(2, 2)])]).unwrap();
        drop(w);
        let (_, r) = Wal::open(&d).unwrap();
        assert_eq!(
            r.entries
                .iter()
                .map(|x| (x.index, x.term))
                .collect::<Vec<_>>(),
            vec![(1, 1), (2, 2)]
        );
    }

    #[test]
    fn corrupted_record_stops_replay() {
        let d = tmpdir("corrupt");
        {
            let (mut w, _) = Wal::open(&d).unwrap();
            w.persist(&[Persist::Append(vec![e(1, 1)])]).unwrap();
            w.persist(&[Persist::Append(vec![e(2, 1)])]).unwrap();
        }
        let p = d.join("wal.log");
        let mut b = fs::read(&p).unwrap();
        let n = b.len();
        b[n - 3] ^= 0xFF;
        fs::write(&p, b).unwrap();
        let (_, r) = Wal::open(&d).unwrap();
        assert_eq!(r.entries.len(), 1);
    }

    #[test]
    fn snapshot_rewrites_wal() {
        let d = tmpdir("snap");
        {
            let (mut w, _) = Wal::open(&d).unwrap();
            w.persist(&[
                Persist::HardState(HardState {
                    term: 2,
                    voted_for: None,
                }),
                Persist::Append((1..=10).map(|i| e(i, 2)).collect()),
            ])
            .unwrap();
            w.persist(&[Persist::Snapshot {
                meta: SnapshotMeta { index: 6, term: 2 },
                data: b"sm".to_vec(),
            }])
            .unwrap();
            w.persist(&[Persist::Append(vec![e(11, 2)])]).unwrap();
        }
        let (_, r) = Wal::open(&d).unwrap();
        assert_eq!(
            r.snapshot.as_ref().unwrap().0,
            SnapshotMeta { index: 6, term: 2 }
        );
        assert_eq!(r.snapshot.unwrap().1, b"sm".to_vec());
        assert_eq!(r.entries.first().unwrap().index, 7);
        assert_eq!(r.entries.last().unwrap().index, 11);
        assert_eq!(r.hs.term, 2);
    }

    #[test]
    fn install_snapshot_then_truncate() {
        let d = tmpdir("install");
        {
            let (mut w, _) = Wal::open(&d).unwrap();
            w.persist(&[Persist::Append((1..=5).map(|i| e(i, 1)).collect())])
                .unwrap();
            // A follower receiving a snapshot that does not match its log.
            w.persist(&[
                Persist::Snapshot {
                    meta: SnapshotMeta { index: 8, term: 3 },
                    data: vec![],
                },
                Persist::Truncate { from: 9 },
            ])
            .unwrap();
            w.persist(&[Persist::Append(vec![e(9, 3)])]).unwrap();
        }
        let (_, r) = Wal::open(&d).unwrap();
        assert_eq!(r.snapshot.unwrap().0.index, 8);
        assert_eq!(
            r.entries.iter().map(|x| x.index).collect::<Vec<_>>(),
            vec![9]
        );
    }
}
