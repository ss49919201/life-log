package database

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func openTestDB(t *testing.T, dir string) *DB {
	t.Helper()
	db, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func mustGet(t *testing.T, db *DB, key, want string) {
	t.Helper()
	got, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	if string(got) != want {
		t.Fatalf("Get(%q) = %q, want %q", key, got, want)
	}
}

func mustNotFound(t *testing.T, db *DB, key string) {
	t.Helper()
	if _, err := db.Get([]byte(key)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get(%q) err = %v, want ErrNotFound", key, err)
	}
}

func dataFileSize(t *testing.T, dir string) int64 {
	t.Helper()
	fi, err := os.Stat(filepath.Join(dir, dataFileName))
	if err != nil {
		t.Fatal(err)
	}
	return fi.Size()
}

func TestRecordEncodeDecode(t *testing.T) {
	for _, rec := range []record{
		{key: []byte("k"), value: []byte("v")},
		{key: []byte("key"), value: []byte{}},
		{key: []byte("gone"), tombstone: true},
	} {
		buf := rec.encode()
		got, size, err := readRecord(bytes.NewReader(buf), 0)
		if err != nil {
			t.Fatalf("readRecord: %v", err)
		}
		if size != int64(len(buf)) {
			t.Errorf("size = %d, want %d", size, len(buf))
		}
		if !bytes.Equal(got.key, rec.key) || !bytes.Equal(got.value, rec.value) || got.tombstone != rec.tombstone {
			t.Errorf("got %+v, want %+v", got, rec)
		}
	}
}

func TestPutGetDelete(t *testing.T) {
	db := openTestDB(t, t.TempDir())

	mustNotFound(t, db, "a")

	if err := db.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "a", "1")

	// 上書き
	if err := db.Put([]byte("a"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	mustGet(t, db, "a", "2")

	if err := db.Delete([]byte("a")); err != nil {
		t.Fatal(err)
	}
	mustNotFound(t, db, "a")

	// 存在しない key の削除はエラーにしない
	if err := db.Delete([]byte("nope")); err != nil {
		t.Fatalf("Delete(nope): %v", err)
	}
}

func TestInvalidInput(t *testing.T) {
	db := openTestDB(t, t.TempDir())

	if err := db.Put(nil, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Errorf("Put empty key err = %v", err)
	}
	if err := db.Delete(nil); !errors.Is(err, ErrEmptyKey) {
		t.Errorf("Delete empty key err = %v", err)
	}
	if err := db.Put(make([]byte, MaxKeySize+1), nil); !errors.Is(err, ErrTooLarge) {
		t.Errorf("Put large key err = %v", err)
	}
}

func TestAppendOnly(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)

	db.Put([]byte("a"), []byte("1"))
	s1 := dataFileSize(t, dir)
	db.Put([]byte("a"), []byte("2"))
	s2 := dataFileSize(t, dir)
	db.Delete([]byte("a"))
	s3 := dataFileSize(t, dir)

	// 上書きも削除もファイルを伸ばすだけ
	if !(s1 < s2 && s2 < s3) {
		t.Fatalf("file sizes = %d, %d, %d; want strictly increasing", s1, s2, s3)
	}
}

func TestReopenRebuildsIndex(t *testing.T) {
	dir := t.TempDir()

	db, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Put([]byte("a"), []byte("3"))
	db.Delete([]byte("b"))
	db.Put([]byte("c"), []byte("4"))
	db.Close()

	db = openTestDB(t, dir)
	mustGet(t, db, "a", "3")
	mustNotFound(t, db, "b")
	mustGet(t, db, "c", "4")
	if n := len(db.Keys()); n != 2 {
		t.Fatalf("len(Keys) = %d, want 2", n)
	}
}

func TestCompact(t *testing.T) {
	dir := t.TempDir()
	db := openTestDB(t, dir)

	for i := range 100 {
		db.Put([]byte("hot"), []byte(fmt.Sprint(i)))
	}
	db.Put([]byte("keep"), []byte("x"))
	db.Put([]byte("tmp"), []byte("y"))
	db.Delete([]byte("tmp"))

	before := dataFileSize(t, dir)
	if err := db.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	after := dataFileSize(t, dir)

	want := record{key: []byte("hot"), value: []byte("99")}.size() +
		record{key: []byte("keep"), value: []byte("x")}.size()
	if after != want {
		t.Fatalf("size after compact = %d (before %d), want %d", after, before, want)
	}

	mustGet(t, db, "hot", "99")
	mustGet(t, db, "keep", "x")
	mustNotFound(t, db, "tmp")

	// Compact 後も書き込みと再起動が正しく動く
	db.Put([]byte("new"), []byte("z"))
	db.Close()

	db = openTestDB(t, dir)
	mustGet(t, db, "hot", "99")
	mustGet(t, db, "keep", "x")
	mustGet(t, db, "new", "z")
	mustNotFound(t, db, "tmp")

	if _, err := os.Stat(filepath.Join(dir, compactFileName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compact file should not remain: %v", err)
	}
}

func TestTruncatedTailIsDiscarded(t *testing.T) {
	dir := t.TempDir()
	db, _ := Open(dir)
	db.Put([]byte("a"), []byte("1"))
	db.Put([]byte("b"), []byte("2"))
	db.Close()

	// 最後のレコードの途中まで書いたところでクラッシュした状況を再現する
	path := filepath.Join(dir, dataFileName)
	full := dataFileSize(t, dir)
	if err := os.Truncate(path, full-3); err != nil {
		t.Fatal(err)
	}

	db = openTestDB(t, dir)
	mustGet(t, db, "a", "1")
	mustNotFound(t, db, "b")

	// 壊れた末尾は切り詰められ、続きから正しく書ける
	firstSize := record{key: []byte("a"), value: []byte("1")}.size()
	if got := dataFileSize(t, dir); got != firstSize {
		t.Fatalf("file size = %d, want %d", got, firstSize)
	}
	db.Put([]byte("c"), []byte("3"))
	db.Close()

	db = openTestDB(t, dir)
	mustGet(t, db, "a", "1")
	mustGet(t, db, "c", "3")
}

func TestCorruptionIsDetected(t *testing.T) {
	dir := t.TempDir()
	db, _ := Open(dir)
	db.Put([]byte("a"), []byte("hello"))
	db.Put([]byte("b"), []byte("world"))

	// 1 件目の value の 1 バイトを書き換える
	path := filepath.Join(dir, dataFileName)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteAt([]byte("J"), headerSize+1) // "hello" の 'h' を 'J' に
	f.Close()

	// 読み込み時に検知される
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("Get err = %v, want ErrCorrupted", err)
	}
	mustGet(t, db, "b", "world")
	db.Close()

	// 起動時の走査でも検知される
	if _, err := Open(dir); !errors.Is(err, ErrCorrupted) {
		t.Fatalf("Open err = %v, want ErrCorrupted", err)
	}
}

func TestLeftoverCompactFileIsRemoved(t *testing.T) {
	dir := t.TempDir()
	db, _ := Open(dir)
	db.Put([]byte("a"), []byte("1"))
	db.Close()

	// Compact の途中（rename 前）でクラッシュした状況
	leftover := filepath.Join(dir, compactFileName)
	os.WriteFile(leftover, []byte("garbage"), 0o644)

	db = openTestDB(t, dir)
	mustGet(t, db, "a", "1")
	if _, err := os.Stat(leftover); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("leftover should be removed: %v", err)
	}
}

func TestClosed(t *testing.T) {
	db, _ := Open(t.TempDir())
	db.Close()

	if err := db.Put([]byte("a"), nil); !errors.Is(err, ErrClosed) {
		t.Errorf("Put err = %v", err)
	}
	if _, err := db.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Errorf("Get err = %v", err)
	}
	if err := db.Compact(); !errors.Is(err, ErrClosed) {
		t.Errorf("Compact err = %v", err)
	}
}

func TestConcurrentAccess(t *testing.T) {
	db := openTestDB(t, t.TempDir())

	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 20 {
				key := []byte(fmt.Sprintf("w%d-%d", w, i))
				if err := db.Put(key, key); err != nil {
					t.Error(err)
				}
				if _, err := db.Get(key); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 5 {
			if err := db.Compact(); err != nil {
				t.Error(err)
			}
		}
	}()
	wg.Wait()

	if n := len(db.Keys()); n != 80 {
		t.Fatalf("len(Keys) = %d, want 80", n)
	}
}
