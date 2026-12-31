/*
 * Copyright (c) 2006-Present, Redis Ltd.
 * All rights reserved.
 *
 * Licensed under your choice of the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
*/

use std::io::{Cursor, Read};

use ::index_result::RSIndexResult;

use crate::Encoder;

mod block_stats;
mod expiration_bit;
mod gc;
mod index;
mod index_result;
mod reader;

/// Dummy encoder which allows defaults for testing, encoding only the delta
#[derive(Clone)]
struct Dummy;

impl Encoder for Dummy {
    type Delta = u32;

    // Small enough that the few-entry fixtures are full blocks, so the GC does not compact
    // them unless a test builds under-filled ones on purpose.
    const RECOMMENDED_BLOCK_ENTRIES: u16 = 3;

    fn encode<W: std::io::Write + std::io::Seek>(
        mut writer: W,
        delta: Self::Delta,
        _record: &RSIndexResult,
    ) -> std::io::Result<usize> {
        writer.write_all(&delta.to_be_bytes())?;

        Ok(4)
    }
}

impl crate::Decoder for Dummy {
    fn decode<'index>(
        cursor: &mut Cursor<&'index [u8]>,
        prev_doc_id: u64,
        result: &mut RSIndexResult<'index>,
    ) -> std::io::Result<()> {
        let mut buffer = [0; 4];
        cursor.read_exact(&mut buffer)?;

        let delta = u32::from_be_bytes(buffer);
        let doc_id = prev_doc_id + (delta as u64);

        result.doc_id = doc_id;
        Ok(())
    }

    fn base_result<'index>() -> RSIndexResult<'index> {
        RSIndexResult::build_virt().build()
    }
}

/// Helper macro to encode a series of doc IDs using the provided encoder. The first ID is encoded
/// as a delta from 0, and each subsequent ID is encoded as a delta from the previous ID.
macro_rules! encode_ids {
    ($encoder:ty, $first_id:expr $(, $doc_id:expr)* ) => {
        {
            let mut writer = Cursor::new(Vec::new());
            <$encoder>::encode(&mut writer, 0, &RSIndexResult::build_virt().doc_id($first_id).build()).unwrap();

            let mut _last_id = $first_id;
            $(
                let delta = $doc_id - _last_id;
                <$encoder>::encode(&mut writer, delta, &RSIndexResult::build_virt().doc_id($doc_id).build()).unwrap();
                _last_id = $doc_id;
            )*
            writer.into_inner()
        }
    };
}

pub(super) use encode_ids;
