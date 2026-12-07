package database

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

// データファイル上の 1 レコードのレイアウト（数値はすべてリトルエンディアン）:
//
//	+---------+-----------+---------+---------+-----+-------+
//	| crc (4) | flags (1) | ksz (4) | vsz (4) | key | value |
//	+---------+-----------+---------+---------+-----+-------+
//	|<------------- header (13 bytes) ------->|
//
// 各フィールドの意味:
//
//	crc   : crc の直後（flags）から value の末尾までの CRC32 (IEEE)
//	flags : flagTombstone が立っていれば削除マーカー
//	ksz   : key のバイト数
//	vsz   : value のバイト数（tombstone なら 0）
const (
	crcSize    = 4
	flagsSize  = 1
	ksizeSize  = 4
	vsizeSize  = 4
	headerSize = crcSize + flagsSize + ksizeSize + vsizeSize

	flagTombstone byte = 1 << 0

	// MaxKeySize と MaxValueSize は key / value の上限。
	// ヘッダーが壊れて巨大なサイズが書かれていたときに、
	// そのまま巨大なメモリを確保してしまわないための歯止めでもある。
	MaxKeySize   = 1 << 16 // 64 KiB
	MaxValueSize = 1 << 26 // 64 MiB
)

// ErrCorrupted はレコードの CRC が一致しないときに返る。
var ErrCorrupted = errors.New("database: corrupted record")

// errTruncated はファイル末尾のレコードが途中で切れているときに返る。
// 書き込みの途中でプロセスが落ちた場合に起こりうる。
var errTruncated = errors.New("database: truncated record")

// record はデコード済みの 1 レコード。
type record struct {
	key       []byte
	value     []byte
	tombstone bool
}

// size はエンコード後のバイト数を返す。
func (r record) size() int64 {
	return int64(headerSize + len(r.key) + len(r.value))
}

// encode はレコードをディスクに書くバイト列に変換する。
func (r record) encode() []byte {
	buf := make([]byte, r.size())

	if r.tombstone {
		buf[crcSize] = flagTombstone
	}
	binary.LittleEndian.PutUint32(buf[crcSize+flagsSize:], uint32(len(r.key)))
	binary.LittleEndian.PutUint32(buf[crcSize+flagsSize+ksizeSize:], uint32(len(r.value)))
	copy(buf[headerSize:], r.key)
	copy(buf[headerSize+len(r.key):], r.value)

	// CRC は最後に、crc フィールド以外の全体に対して計算する。
	binary.LittleEndian.PutUint32(buf[0:], crc32.ChecksumIEEE(buf[crcSize:]))
	return buf
}

// readRecord は r の offset の位置から 1 レコードを読み、CRC を検証して返す。
// 2 つ目の戻り値はそのレコードのバイト数（= 次のレコードまでの距離）。
//
// ファイルがちょうど offset で終わっていれば io.EOF、
// レコードが途中で切れていれば errTruncated、CRC が合わなければ ErrCorrupted を返す。
func readRecord(r io.ReaderAt, offset int64) (record, int64, error) {
	header := make([]byte, headerSize)
	n, err := r.ReadAt(header, offset)
	if n == 0 && err == io.EOF {
		return record{}, 0, io.EOF
	}
	if n < headerSize {
		if err == io.EOF {
			return record{}, 0, errTruncated
		}
		return record{}, 0, err
	}

	flags := header[crcSize]
	ksz := binary.LittleEndian.Uint32(header[crcSize+flagsSize:])
	vsz := binary.LittleEndian.Uint32(header[crcSize+flagsSize+ksizeSize:])

	if ksz > MaxKeySize || vsz > MaxValueSize {
		return record{}, 0, ErrCorrupted
	}

	body := make([]byte, int64(ksz)+int64(vsz))
	if n, err := r.ReadAt(body, offset+headerSize); n < len(body) {
		if err == io.EOF {
			return record{}, 0, errTruncated
		}
		return record{}, 0, err
	}

	crc := crc32.NewIEEE()
	crc.Write(header[crcSize:])
	crc.Write(body)
	if crc.Sum32() != binary.LittleEndian.Uint32(header[0:]) {
		return record{}, 0, ErrCorrupted
	}

	rec := record{
		key:       body[:ksz],
		value:     body[ksz:],
		tombstone: flags&flagTombstone != 0,
	}
	return rec, rec.size(), nil
}
