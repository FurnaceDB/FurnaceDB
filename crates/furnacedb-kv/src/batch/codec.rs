//! WAL batch binary codec: length calculation, encode, decode and legacy tolerance.

use super::*;

impl Batch {
    /// Exact byte length of [`Batch::encode`].
    pub fn encoded_len(&self) -> usize {
        let mut n = 4 + 8;
        for op in &self.ops {
            n += 1 + varint_len(op.key.len() as u64) + op.key.len();
            if !op.is_tombstone() {
                n += varint_len(op.value.len() as u64) + op.value.len();
            }
            if op.kind == Kind::DELETE_SIZED {
                n += varint_len(op.extra);
            }
        }
        n += varint_len(self.log_datas.len() as u64);
        for d in &self.log_datas {
            n += varint_len(d.len() as u64) + d.len();
        }
        n += varint_len(self.range_dels.len() as u64);
        for r in &self.range_dels {
            n += varint_len(r.start.len() as u64) + r.start.len();
            n += varint_len(r.end.len() as u64) + r.end.len();
        }
        n += varint_len(self.range_keys.len() as u64);
        for r in &self.range_keys {
            n += 1 + varint_len(r.start.len() as u64) + r.start.len();
            n += varint_len(r.end.len() as u64) + r.end.len();
            n += varint_len(r.suffix.len() as u64) + r.suffix.len();
            if r.kind == 1 {
                n += varint_len(r.value.len() as u64) + r.value.len();
            }
        }
        n
    }

    /// Encode into the WAL batch format (point ops + extension sections).
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.encoded_len());
        out.extend_from_slice(&(self.ops.len() as u32).to_le_bytes());
        out.extend_from_slice(&self.seq.to_le_bytes());
        for op in &self.ops {
            out.push(op.kind.to_u8());
            append_uvarint(&mut out, op.key.len() as u64);
            out.extend_from_slice(&op.key);
            if !op.is_tombstone() {
                append_uvarint(&mut out, op.value.len() as u64);
                out.extend_from_slice(&op.value);
            } else if op.kind == Kind::DELETE_SIZED {
                append_uvarint(&mut out, op.extra);
            }
        }
        append_uvarint(&mut out, self.log_datas.len() as u64);
        for d in &self.log_datas {
            append_uvarint(&mut out, d.len() as u64);
            out.extend_from_slice(d);
        }
        append_uvarint(&mut out, self.range_dels.len() as u64);
        for r in &self.range_dels {
            append_uvarint(&mut out, r.start.len() as u64);
            out.extend_from_slice(&r.start);
            append_uvarint(&mut out, r.end.len() as u64);
            out.extend_from_slice(&r.end);
        }
        append_uvarint(&mut out, self.range_keys.len() as u64);
        for r in &self.range_keys {
            out.push(r.kind);
            append_uvarint(&mut out, r.start.len() as u64);
            out.extend_from_slice(&r.start);
            append_uvarint(&mut out, r.end.len() as u64);
            out.extend_from_slice(&r.end);
            append_uvarint(&mut out, r.suffix.len() as u64);
            out.extend_from_slice(&r.suffix);
            if r.kind == 1 {
                append_uvarint(&mut out, r.value.len() as u64);
                out.extend_from_slice(&r.value);
            }
        }
        out
    }

    /// Decode a WAL batch, tolerating old prefixes and ignoring trailing
    /// extension sections it does not understand.
    pub fn decode(data: &[u8]) -> Result<Batch> {
        if data.len() < 12 {
            return Err(Error::Corruption);
        }
        let n = get_u32_le(data, 0).ok_or(Error::Corruption)?;
        let seq = get_u64_le(data, 4).ok_or(Error::Corruption)?;
        let mut pos = 12usize;

        fn read_uvarint(data: &[u8], pos: &mut usize) -> Result<u64> {
            let (v, n) = decode_uvarint(&data[*pos..]).map_err(|_| Error::Corruption)?;
            *pos += n;
            Ok(v)
        }
        fn read_slice<'a>(data: &'a [u8], pos: &mut usize, length: u64) -> Result<&'a [u8]> {
            let s = checked_slice(data, *pos, length).map_err(|_| Error::Corruption)?;
            *pos += s.len();
            Ok(s)
        }

        let mut batch = Batch {
            seq,
            ..Batch::default()
        };
        // Use checkpointed positions so malformed mid-batch input does not
        // leave a partially decoded batch exposed.
        let mut ops = Vec::new();
        for _ in 0..n {
            if pos + 1 > data.len() {
                return Err(Error::Corruption);
            }
            let kind = Kind(data[pos]);
            match kind {
                Kind::SET | Kind::MERGE | Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED => {}
                _ => return Err(Error::Corruption),
            }
            pos += 1;
            let kl = read_uvarint(data, &mut pos)?;
            let ks = read_slice(data, &mut pos, kl)?;
            let mut vs: Vec<u8> = Vec::new();
            let mut extra = 0u64;
            let tombstone = matches!(kind, Kind::DEL | Kind::SINGLE_DEL | Kind::DELETE_SIZED);
            if !tombstone {
                let vl = read_uvarint(data, &mut pos)?;
                vs = read_slice(data, &mut pos, vl)?.to_vec();
            } else if kind == Kind::DELETE_SIZED {
                extra = read_uvarint(data, &mut pos)?;
            }
            ops.push(Op {
                kind,
                key: ks.to_vec(),
                value: vs,
                extra,
            });
        }
        batch.ops = ops;

        let mut logs = Vec::new();
        if pos < data.len() {
            let nl = read_uvarint(data, &mut pos)?;
            if nl > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nl {
                let dl = read_uvarint(data, &mut pos)?;
                let ds = read_slice(data, &mut pos, dl)?;
                logs.push(ds.to_vec());
            }
        }
        batch.log_datas = logs;

        let mut dels = Vec::new();
        if pos < data.len() {
            let nr = read_uvarint(data, &mut pos)?;
            if nr > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nr {
                let sl = read_uvarint(data, &mut pos)?;
                let ss = read_slice(data, &mut pos, sl)?.to_vec();
                let el = read_uvarint(data, &mut pos)?;
                let es = read_slice(data, &mut pos, el)?.to_vec();
                dels.push(RangeDelOp { start: ss, end: es });
            }
        }
        batch.range_dels = dels;

        let mut rks = Vec::new();
        if pos < data.len() {
            let nk = read_uvarint(data, &mut pos)?;
            if nk > (data.len() - pos) as u64 {
                return Err(Error::Corruption);
            }
            for _ in 0..nk {
                if pos + 1 > data.len() {
                    return Err(Error::Corruption);
                }
                let rk_kind = data[pos];
                if !(1..=3).contains(&rk_kind) {
                    return Err(Error::Corruption);
                }
                pos += 1;
                let sl = read_uvarint(data, &mut pos)?;
                let ss = read_slice(data, &mut pos, sl)?.to_vec();
                let el = read_uvarint(data, &mut pos)?;
                let es = read_slice(data, &mut pos, el)?.to_vec();
                let xl = read_uvarint(data, &mut pos)?;
                let xs = read_slice(data, &mut pos, xl)?.to_vec();
                let mut vs = Vec::new();
                if rk_kind == 1 {
                    let vl = read_uvarint(data, &mut pos)?;
                    vs = read_slice(data, &mut pos, vl)?.to_vec();
                }
                rks.push(RangeKeyOp {
                    kind: rk_kind,
                    start: ss,
                    end: es,
                    suffix: xs,
                    value: vs,
                });
            }
        }
        batch.range_keys = rks;
        Ok(batch)
    }
}

/// Decode a WAL-encoded batch.
pub fn decode_batch(data: &[u8]) -> Result<Batch> {
    Batch::decode(data)
}
