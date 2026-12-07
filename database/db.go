// Package database は学習用の Bitcask 方式キーバリューストア。
//
// 仕組みは次のとおり。
//
//   - データはひとつのファイルに「追記のみ」で書く。上書きはしない。
//   - メモリ上のハッシュマップ（インデックス）が key → ファイル上の位置 を持つ。
//     Get はインデックスを引いて 1 回のディスク読み込みで値を返す。
//   - Delete は「削除マーカー（tombstone）」を追記し、インデックスから消す。
//   - 起動時はファイルを先頭から走査してインデックスを作り直す。
//   - 古い値や tombstone が溜まったら Compact で生きているレコードだけの
//     新しいファイルを作り、差し替える。
//   - 各レコードに CRC32 を付けて、読み込み時に破損を検知する。
//
// 参考: https://riak.com/assets/bitcask-intro.pdf
package database

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	dataFileName    = "data.log"
	compactFileName = "data.log.compact"
)

var (
	// ErrNotFound は key が存在しないときに返る。
	ErrNotFound = errors.New("database: key not found")
	// ErrEmptyKey は空の key を渡したときに返る。
	ErrEmptyKey = errors.New("database: empty key")
	// ErrClosed は Close 後に操作したときに返る。
	ErrClosed = errors.New("database: closed")
	// ErrTooLarge は key や value が上限を超えたときに返る。
	ErrTooLarge = errors.New("database: key or value too large")
)

// position はインデックスの値。レコードがファイルのどこにあるかを表す。
type position struct {
	offset int64 // レコード先頭のオフセット
	size   int64 // レコード全体（ヘッダー含む）のバイト数
}

// DB は Bitcask 方式の KV ストア。複数の goroutine から安全に使える。
type DB struct {
	mu     sync.RWMutex
	dir    string
	file   *os.File
	offset int64 // 次にレコードを書き込む位置（= ファイルサイズ）
	index  map[string]position
	closed bool
}

// Open は dir 配下のデータファイルを開く（なければ作る）。
// 既存データがあればファイルを走査してインデックスを再構築する。
func Open(dir string) (*DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	// 前回の Compact が途中で落ちていた場合の残骸を消す。
	// rename 前なら元のデータファイルが正なので捨ててよい。
	if err := os.Remove(filepath.Join(dir, compactFileName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	f, err := os.OpenFile(filepath.Join(dir, dataFileName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}

	db := &DB{dir: dir, file: f}
	if err := db.loadIndex(); err != nil {
		f.Close()
		return nil, err
	}
	return db, nil
}

// loadIndex はデータファイルを先頭から読み、key ごとに最後に書かれた位置を
// インデックスに入れる。tombstone を見たらその key をインデックスから消す。
func (db *DB) loadIndex() error {
	db.index = make(map[string]position)

	var offset int64
	for {
		rec, size, err := readRecord(db.file, offset)
		if err == io.EOF {
			break
		}
		if errors.Is(err, errTruncated) {
			// 書き込み途中でクラッシュした末尾のゴミ。切り詰めて続行する。
			if err := db.file.Truncate(offset); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return fmt.Errorf("load index at offset %d: %w", offset, err)
		}

		if rec.tombstone {
			delete(db.index, string(rec.key))
		} else {
			db.index[string(rec.key)] = position{offset: offset, size: size}
		}
		offset += size
	}

	db.offset = offset
	return nil
}

// Put は key に value を書き込む。既存の値は上書きされる（ファイル上は追記）。
func (db *DB) Put(key, value []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if len(key) > MaxKeySize || len(value) > MaxValueSize {
		return ErrTooLarge
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}

	pos, err := db.append(record{key: key, value: value})
	if err != nil {
		return err
	}
	db.index[string(key)] = pos
	return nil
}

// Get は key の値を返す。なければ ErrNotFound を返す。
func (db *DB) Get(key []byte) ([]byte, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return nil, ErrClosed
	}

	pos, ok := db.index[string(key)]
	if !ok {
		return nil, ErrNotFound
	}

	rec, _, err := readRecord(db.file, pos.offset)
	if err != nil {
		return nil, err
	}
	return rec.value, nil
}

// Delete は key を削除する。key がなくてもエラーにはしない。
func (db *DB) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}

	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}

	if _, ok := db.index[string(key)]; !ok {
		return nil
	}
	if _, err := db.append(record{key: key, tombstone: true}); err != nil {
		return err
	}
	delete(db.index, string(key))
	return nil
}

// Keys は存在する key の一覧を返す（順序は不定）。
func (db *DB) Keys() [][]byte {
	db.mu.RLock()
	defer db.mu.RUnlock()

	keys := make([][]byte, 0, len(db.index))
	for k := range db.index {
		keys = append(keys, []byte(k))
	}
	return keys
}

// append はレコードをファイル末尾に書き、fsync してから位置を返す。
// 呼び出し側で db.mu の書き込みロックを取っていること。
func (db *DB) append(rec record) (position, error) {
	buf := rec.encode()
	if _, err := db.file.WriteAt(buf, db.offset); err != nil {
		return position{}, err
	}
	// 学習用なので毎回 fsync して耐久性を優先する（そのぶん遅い）。
	if err := db.file.Sync(); err != nil {
		return position{}, err
	}

	pos := position{offset: db.offset, size: int64(len(buf))}
	db.offset += pos.size
	return pos, nil
}

// Compact は生きているレコードだけを新しいファイルに書き出し、
// 元のデータファイルと差し替える。古い値と tombstone の分だけファイルが縮む。
//
// 手順:
//  1. data.log.compact に生きているレコードをコピーする
//  2. fsync する
//  3. rename で data.log に置き換える（rename はアトミック）
//
// 3 の前にクラッシュしても元の data.log が残るので、データは失われない。
func (db *DB) Compact() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return ErrClosed
	}

	tmpPath := filepath.Join(db.dir, compactFileName)
	tmp, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	// 失敗時に一時ファイルを片付ける。成功時は rename 済みなので何もしない。
	ok := false
	defer func() {
		if !ok {
			tmp.Close()
			os.Remove(tmpPath)
		}
	}()

	newIndex := make(map[string]position, len(db.index))
	var offset int64
	for key, pos := range db.index {
		// レコードは CRC ごとそのままコピーできる。
		buf := make([]byte, pos.size)
		if _, err := db.file.ReadAt(buf, pos.offset); err != nil {
			return err
		}
		if _, err := tmp.WriteAt(buf, offset); err != nil {
			return err
		}
		newIndex[key] = position{offset: offset, size: pos.size}
		offset += pos.size
	}

	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, filepath.Join(db.dir, dataFileName)); err != nil {
		return err
	}
	if err := syncDir(db.dir); err != nil {
		return err
	}
	ok = true

	db.file.Close()
	db.file = tmp
	db.index = newIndex
	db.offset = offset
	return nil
}

// Close はデータファイルを閉じる。
func (db *DB) Close() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.closed {
		return nil
	}
	db.closed = true
	return db.file.Close()
}

// syncDir はディレクトリを fsync して、rename の結果をディスクに確定させる。
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
