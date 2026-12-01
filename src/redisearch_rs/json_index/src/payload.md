An owned document field payload. Publish it only after any required sortable conversion succeeds.

| Payload | Document field shape |
| --- | --- |
| [`Self::Null`] | Explicit JSON null. |
| [`Self::String`] | Single text, tag, geo or geometry string. |
| [`Self::Number`] | Single numeric value. |
| [`Self::Strings`] | Ordered collection of non-null text, tag or geo strings. |
| [`Self::Numbers`] | Ordered collection of non-null numeric values. |
| [`Self::Blob`] | Single dense vector or interleaved little-endian sparse vector pairs. |
| [`Self::Blobs`] | Concatenated dense vector bytes and number of non-null vectors. |
