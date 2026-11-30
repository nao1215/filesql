package reader

import (
	"bytes"
	"encoding/binary"
	"math/big"
	"testing"

	"github.com/parquet-go/parquet-go/format"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cursorOver points a thrift cursor at data, past a prefix of junk, so a
// window that does not start at offset zero is what every case walks.
func cursorOver(data []byte) *thriftCursor {
	const junk = 3
	file := append(bytes.Repeat([]byte{0xFF}, junk), data...)
	cursor := &thriftCursor{at: bytes.NewReader(file)}
	cursor.reset(junk, int64(len(file)))
	return cursor
}

// TestThriftCursorOnTheEdgesOfItsWindow pins the walk at the edges of what it
// accepts: a value that takes exactly the bytes left, the largest field id and
// length thrift writes, the deepest nesting allowed, and a compressed size of
// zero or below.
func TestThriftCursorOnTheEdgesOfItsWindow(t *testing.T) {
	t.Parallel()

	t.Run("page headers", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			data    []byte
			want    int64
			wantErr string
		}{
			{name: "a compressed size of zero", data: []byte{0x35, 0x00, 0x00}, want: 0},
			{name: "a compressed size of minus one", data: []byte{0x35, 0x01, 0x00}, wantErr: "it states no compressed page size"},
			{
				name: "a field named by the largest id thrift has",
				// An i32 at field 32767 written with its id, then field 3.
				data: []byte{0x05, 0xFE, 0xFF, 0x03, 0x02, 0x05, 0x06, 84, 0x00},
				want: 42,
			},
			{name: "a field named by an id past it", data: []byte{0x05, 0x80, 0x80, 0x04, 0x02, 0x00}, wantErr: "it names a field id no thrift structure has"},
			{name: "a list of false booleans", data: []byte{0x19, 0x22, 0x02, 0x02, 0x25, 84, 0x00}, want: 42},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				cursor := cursorOver(tt.data)
				got, err := cursor.pageHeader()
				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
				assert.Equal(t, int64(len(tt.data)), cursor.read())
			})
		}
	})

	t.Run("a header cut short by its window is refused though the file goes on", func(t *testing.T) {
		t.Parallel()

		file := []byte{0xFF, 0xFF, 0x35, 84, 0x00}
		cursor := &thriftCursor{at: bytes.NewReader(file)}
		cursor.reset(2, 3)
		_, err := cursor.pageHeader()
		require.Error(t, err)
	})

	t.Run("values", func(t *testing.T) {
		t.Parallel()

		tests := []struct {
			name    string
			typ     byte
			data    []byte
			wantErr string
		}{
			{name: "bytes that take the rest of the window", typ: thriftBinary, data: []byte{0x02, 'h', 'i'}},
			{name: "bytes one past the window", typ: thriftBinary, data: []byte{0x03, 'h', 'i'}, wantErr: "it declares 3 bytes in 2"},
			{name: "a list as long as the window", typ: thriftList, data: []byte{0x23, 0x01, 0x02}},
			{name: "a map as long as the window", typ: thriftMap, data: []byte{0x02, 0x31, 0x0A, 0x0B}},
			{name: "a map whose key is a byte and whose value is bytes", typ: thriftMap, data: []byte{0x01, 0x38, 0x41, 0x02, 'h', 'i'}},
			{name: "lists nested as deep as allowed", typ: thriftList, data: append(bytes.Repeat([]byte{0x19}, thriftMaxDepth), 0x09)},
			{name: "lists nested past it", typ: thriftList, data: append(bytes.Repeat([]byte{0x19}, thriftMaxDepth+1), 0x09), wantErr: "it nests deeper"},
			{name: "map values nested past it", typ: thriftMap, data: bytes.Repeat([]byte{0x01, 0x3B, 0x00}, thriftMaxDepth+2), wantErr: "it nests deeper"},
			{name: "map keys nested past it", typ: thriftMap, data: bytes.Repeat([]byte{0x01, 0xB3}, thriftMaxDepth+2), wantErr: "it nests deeper"},
		}
		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				t.Parallel()

				cursor := cursorOver(tt.data)
				err := cursor.skip(tt.typ, 0)
				if tt.wantErr != "" {
					require.Error(t, err)
					assert.Contains(t, err.Error(), tt.wantErr)
					return
				}
				require.NoError(t, err)
				assert.Equal(t, int64(len(tt.data)), cursor.read())
			})
		}
	})

	t.Run("lengths", func(t *testing.T) {
		t.Parallel()

		got, err := cursorOver([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0x07}).length()
		require.NoError(t, err)
		assert.Equal(t, int64(1<<31-1), got)

		_, err = cursorOver([]byte{0x80, 0x80, 0x80, 0x80, 0x08}).length()
		assert.ErrorContains(t, err, "past what thrift writes")
	})
}

// parquetTail is a file of size bytes whose last eight declare a footer of
// declared bytes.
func parquetTail(size int, declared uint32) []byte {
	file := make([]byte, size)
	copy(file, parquetMagic)
	binary.LittleEndian.PutUint32(file[size-8:], declared)
	copy(file[size-4:], parquetMagic)
	return file
}

// TestParquetFooterFitsOnItsEdges pins the smallest file that can hold a
// footer and a footer that takes exactly the bytes in front of it.
func TestParquetFooterFitsOnItsEdges(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		size     int
		declared uint32
		wantErr  string
	}{
		{name: "the smallest file, with an empty footer", size: 12, declared: 0},
		{name: "one byte short of the smallest file", size: 11, declared: 0, wantErr: "too short to hold a footer"},
		{name: "a footer that takes every byte there is", size: 16, declared: 4},
		{name: "a footer one byte longer than that", size: 15, declared: 4, wantErr: "footer declares 4 bytes in a file of 15"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			file := parquetTail(tt.size, tt.declared)
			err := parquetFooterFits(bytes.NewReader(file), int64(len(file)))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestParquetPagesFitOnTheirEdges pins a column chunk that ends exactly where
// the file does, one that starts at the file's end and holds nothing, and the
// dictionary page that moves where a chunk starts.
func TestParquetPagesFitOnTheirEdges(t *testing.T) {
	t.Parallel()

	// Four bytes the walk cannot read as a page header, then one page header
	// declaring two bytes of page, then those two bytes.
	file := []byte{0xFF, 0xFF, 0xFF, 0xFF, 0x35, 0x04, 0x00, 0xAA, 0xBB}
	size := int64(len(file))
	chunk := func(data, dictionary, length int64) *format.FileMetaData {
		return &format.FileMetaData{RowGroups: []format.RowGroup{{Columns: []format.ColumnChunk{{
			MetaData: format.ColumnMetaData{DataPageOffset: data, DictionaryPageOffset: dictionary, TotalCompressedSize: length},
		}}}}}
	}

	tests := []struct {
		name    string
		meta    *format.FileMetaData
		wantErr string
	}{
		{name: "a chunk that ends at the file's end, with a dictionary offset of zero", meta: chunk(4, 0, 5)},
		{name: "a chunk one byte past it", meta: chunk(4, 0, 6), wantErr: "claims 6 bytes at offset 4"},
		{name: "an empty chunk at the file's end", meta: chunk(size, 0, 0)},
		{name: "a chunk before the file", meta: chunk(-1, 0, 0), wantErr: "claims 0 bytes at offset -1"},
		{name: "a dictionary page in front of the data page", meta: chunk(7, 4, 5)},
		{name: "a page shorter than its chunk", meta: chunk(4, 0, 4), wantErr: "past the chunk's end at 8"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := parquetPagesFit(bytes.NewReader(file), size, tt.meta)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}
}

// TestParquetValueTextOnItsEdges pins how a DECIMAL, a two's-complement byte
// array and a float are spelled at the edges of their rules.
func TestParquetValueTextOnItsEdges(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		unscaled int64
		scale    int32
		want     string
	}{
		{12345, 0, "12345"},
		{123, -2, "12300"},
		{12345, 2, "123.45"},
		{45, 2, "0.45"},
		{5, 2, "0.05"},
		{-5, 2, "-0.05"},
	} {
		assert.Equal(t, tt.want, decimalText(big.NewInt(tt.unscaled), tt.scale), "decimalText(%d, %d)", tt.unscaled, tt.scale)
	}

	assert.Equal(t, int64(0), twosComplementBig(nil).Int64())
	assert.Equal(t, int64(127), twosComplementBig([]byte{0x7F}).Int64())
	assert.Equal(t, int64(-128), twosComplementBig([]byte{0x80}).Int64())
	assert.Equal(t, int64(-1), twosComplementBig([]byte{0xFF, 0xFF}).Int64())

	for in, want := range map[float64]string{
		0: "0", 1e-4: "0.0001", -1e-4: "-0.0001", 9.9e-5: "9.9e-05",
		2500000: "2500000", 1e17: "1e+17", 99999999999999984: "99999999999999980",
	} {
		assert.Equal(t, want, formatFloatDigits(in, 64), "formatFloatDigits(%v)", in)
	}
}
