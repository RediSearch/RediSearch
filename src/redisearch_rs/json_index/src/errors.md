Conversion failures. The caller maps these to Redis's error codes and wording.

| Failure | Condition |
| --- | --- |
| [`Self::DiskMatches`] | More than one path match for a field subject to disk restrictions. |
| [`Self::DiskArray`] | A literal array for a field subject to disk restrictions. |
| [`Self::StringType`] | Scalar string incompatible with the field type. |
| [`Self::NumberType`] | Scalar number incompatible with the field type. |
| [`Self::BooleanType`] | Boolean used outside a tag field. |
| [`Self::GeometryArray`] | A literal array used for geometry. |
| [`Self::ObjectType`] | An object used for a field that does not accept objects. |
| [`Self::GeometryObject`] | Geometry recognizes objects during type validation but cannot index them. |
| [`Self::UnsupportedArray`] | An array or multiple matches for a field that cannot index the collection. |
| [`Self::StringElement`] | Non-null, non-string element in a text, tag or geo collection. |
| [`Self::NumberElement`] | Non-null, non-numeric element in a numeric collection. |
| [`Self::EmptyVector`] | Empty array where a dense vector is expected. |
| [`Self::VectorLength`] | Flat vector length disagrees with the schema dimension. |
| [`Self::VectorShape`] | Invalid first element, multiple vectors where disabled, or invalid inner vector shape. |
| [`Self::TypedVectorElements`] | An integer vector target rejected the named floating-point source format. |
| [`Self::VectorElement`] | Scalar fallback rejected the element at this zero-based offset. |
| [`Self::TextSize`] | The string collection cannot be reserved. |
| [`Self::VectorSize`] | Unrepresentable dense blob size, failed reservation, or a destination length mismatch. |
| [`Self::MultiVectorSize`] | The combined dense vector blobs cannot be reserved. |
| [`Self::SparseSize`] | The interleaved sparse pairs cannot be reserved. |
| [`Self::SparseArray`] | An indices or values member is not an array. |
| [`Self::SparseLength`] | The two sparse arrays have different lengths. |
| [`Self::SparseMissing`] | The object did not have both required members. |
| [`Self::SparseElement`] | The named sparse array yielded an invalid element at this zero-based offset. |
| [`Self::ShortRead`] | The provider ended before its declared count of matches or array elements. |
