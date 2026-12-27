package diffstore

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/readerr"
	"github.com/kuasar-sandbox/accelerator/pkg/sparse"
	"golang.org/x/sys/unix"
)

func TestBlockCOWDiffEncryptionOptions(t *testing.T) {
	key := testDiffKey(0x11)
	for _, test := range []struct {
		name    string
		options []DiskOption
	}{
		{name: "duplicate encryption", options: []DiskOption{WithDiffEncryption(key, false), WithDiffEncryption(key, true)}},
		{name: "nil option", options: []DiskOption{nil}},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "diff")
			if _, err := OpenDisk(path, nil, DiffInit{CreateSize: cowBlockSize}, test.options...); err == nil {
				t.Fatal("invalid option was accepted")
			}
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("invalid option created target: %v", err)
			}
		})
	}
}

func TestEncryptedBlockCOWPolicyAndReopen(t *testing.T) {
	const size = 4 * cowBlockSize
	dir := t.TempDir()
	path := filepath.Join(dir, "active.diff")
	baseData := patternedBytes(size)
	base := &fakeReader{data: baseData}
	key := testDiffKey(0x21)

	cow, err := OpenDisk(path, base, DiffInit{CreateSize: size}, WithDiffEncryption(key, false))
	if err != nil {
		t.Fatal(err)
	}
	if !cow.diff.(*diffFile).encrypted || cow.Size() != size || cow.DirtyCount() != 0 {
		t.Fatalf("fresh encrypted diff: encrypted=%t size=%d dirty=%d", cow.diff.(*diffFile).encrypted, cow.Size(), cow.DirtyCount())
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != singleBodyOffset(size)+size {
		t.Fatalf("physical size=%d want=%d", info.Size(), singleBodyOffset(size)+size)
	}

	payload := bytes.Repeat([]byte{0xa5}, 512)
	const writeOffset = cowBlockSize + 512
	if n, err := cow.WriteAt(payload, writeOffset); err != nil || n != len(payload) {
		t.Fatalf("WriteAt=%d err=%v", n, err)
	}
	want := append([]byte(nil), baseData...)
	copy(want[writeOffset:], payload)
	got := make([]byte, size)
	if n, err := cow.ReadAt(got, 0); err != nil || n != len(got) {
		t.Fatalf("ReadAt=%d err=%v", n, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("encrypted COW logical view mismatch")
	}
	if err := cow.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}

	physical, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(physical[:len(diffMagic)], diffMagic[:]) {
		t.Fatalf("encrypted magic=%x", physical[:len(diffMagic)])
	}
	bodyBlock := physical[singleBodyOffset(size)+cowBlockSize : singleBodyOffset(size)+2*cowBlockSize]
	if bytes.Equal(bodyBlock, want[cowBlockSize:2*cowBlockSize]) {
		t.Fatal("encrypted body stored plaintext")
	}

	if _, err := OpenDisk(path, base, DiffInit{Existing: true}); !errors.Is(err, ErrDiffEncryptionRequired) {
		t.Fatalf("off encrypted open error=%v", err)
	}
	wrong := testDiffKey(0x22)
	if _, err := OpenDisk(path, base, DiffInit{Existing: true}, WithDiffEncryption(wrong, true)); !errors.Is(err, ErrDiffAuthentication) {
		t.Fatalf("wrong key error=%v", err)
	}
	reopened, err := OpenDisk(path, base, DiffInit{Existing: true}, WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.DirtyCount() != 1 {
		t.Fatalf("reopened dirty=%d want=1", reopened.DirtyCount())
	}
	clear(got)
	if _, err := reopened.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("reopened encrypted COW logical view mismatch")
	}

	plainPath := filepath.Join(dir, "legacy.diff")
	plain, err := OpenDisk(plainPath, nil, DiffInit{CreateSize: size})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := plain.WriteAt(bytes.Repeat([]byte{0x42}, cowBlockSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(plainPath)
	auto, err := OpenDisk(plainPath, nil, DiffInit{Existing: true}, WithDiffEncryption(key, false))
	if err != nil {
		t.Fatalf("auto plaintext: %v", err)
	}
	if auto.diff.(*diffFile).encrypted {
		t.Fatal("auto rewrote an existing plaintext diff")
	}
	if err := auto.Close(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(plainPath)
	if !bytes.Equal(after, before) {
		t.Fatal("auto modified an existing plaintext diff")
	}
	if _, err := OpenDisk(plainPath, nil, DiffInit{Existing: true}, WithDiffEncryption(key, true)); !errors.Is(err, ErrDiffPlaintextForbidden) {
		t.Fatalf("required plaintext error=%v", err)
	}
}

func TestEncryptedDiffHeaderValidation(t *testing.T) {
	key := testDiffKey(0x31)
	create := func(t *testing.T) string {
		t.Helper()
		path := filepath.Join(t.TempDir(), "active.diff")
		cow, err := OpenDisk(path, nil, DiffInit{CreateSize: cowBlockSize}, WithDiffEncryption(key, false))
		if err != nil {
			t.Fatal(err)
		}
		if err := cow.Close(); err != nil {
			t.Fatal(err)
		}
		return path
	}
	open := func(path string, required bool) error {
		cow, err := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, required))
		if cow != nil {
			_ = cow.Close()
		}
		return err
	}

	for _, test := range []struct {
		name   string
		mutate func(t *testing.T, path string)
	}{
		{name: "version", mutate: func(t *testing.T, path string) {
			mutateDiffBytes(t, path, func(body []byte) { binaryPutUint16(body[8:10], 2) })
		}},
		{name: "prefix-size", mutate: func(t *testing.T, path string) {
			mutateDiffBytes(t, path, func(body []byte) { binaryPutUint16(body[10:12], 15) })
		}},
		{name: "flags", mutate: func(t *testing.T, path string) { mutateDiffBytes(t, path, func(body []byte) { body[15] = 2 }) }},
		{name: "authentication", mutate: func(t *testing.T, path string) {
			mutateDiffBytes(t, path, func(body []byte) { body[diffPrefixSize+7] ^= 0x80 })
		}},
		{name: "padding", mutate: func(t *testing.T, path string) { mutateDiffBytes(t, path, func(body []byte) { body[300] = 1 }) }},
		{name: "truncated", mutate: func(t *testing.T, path string) {
			info, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(path, info.Size()-1); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "appended", mutate: func(t *testing.T, path string) {
			f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.Write([]byte{0}); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := create(t)
			test.mutate(t, path)
			if err := open(path, false); err == nil {
				t.Fatal("damaged encrypted diff was accepted")
			}
		})
	}

	for _, test := range []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "logical-size", mutate: func(header []byte) { clear(header[0:8]) }},
		{name: "block-size", mutate: func(header []byte) { header[11] ^= 1 }},
		{name: "data-unit-size", mutate: func(header []byte) { header[15] ^= 1 }},
		{name: "body-offset", mutate: func(header []byte) { header[19] ^= 1 }},
		{name: "key-size", mutate: func(header []byte) { header[47] ^= 1 }},
		{name: "reserved", mutate: func(header []byte) { header[112] = 1 }},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := create(t)
			rewrapDiffHeader(t, path, key, test.mutate)
			if err := open(path, false); err == nil {
				t.Fatal("invalid authenticated metadata was accepted")
			}
		})
	}

	t.Run("magic-required", func(t *testing.T) {
		path := create(t)
		mutateDiffBytes(t, path, func(body []byte) { body[0] ^= 1 })
		if err := open(path, true); !errors.Is(err, ErrFormat) {
			t.Fatalf("required damaged magic error=%v", err)
		}
	})

	t.Run("near-magic-plaintext-auto", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "legacy.diff")
		body := make([]byte, cowBlockSize)
		copy(body, diffMagic[:])
		body[len(diffMagic)-1] ^= 1
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		if cow, err := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, false)); !errors.Is(err, ErrFormat) {
			if cow != nil {
				_ = cow.Close()
			}
			t.Fatalf("legacy plaintext accepted: %v", err)
		}
	})

	t.Run("old-aes-siv-v1", func(t *testing.T) {
		const oldHeader = "894b44585453310a00010010000000000170cd897df89cc598b26de657afb7b70b74d8d642451e27f413a9db206efb46a51c2090af40fd8401a2e25f681a19320b5bc87531fb226083b31876d4c89902deb97766b2a600065e3f92ba3323a39a72dce34d4ef9f5e1f59201522f607b0e43cb11d0f1fc948e49f35f8d7dd1f09d2f8f93d97561147dfce80130e919d719c496e7703c11bb326cc2c9479f61c7f42c"
		const oldLogicalSize = 256 * diffDataUnitSize
		path := filepath.Join(t.TempDir(), "old-siv.diff")
		body := make([]byte, diffHeaderRegionSize+oldLogicalSize)
		copy(body, mustDecodeHex(t, oldHeader))
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(testDiffKey(0x41), false)); !errors.Is(err, ErrFormat) {
			t.Fatalf("old AES-SIV diff error=%v", err)
		}
	})
}

func TestEncryptedDiffGoldenAndRandomKeys(t *testing.T) {
	key := testDiffKey(0x41)
	rawKey := mustDecodeHex(t, "27182818284590452353602874713526624977572470936999595749669676273141592653589793238462643383279502884197169399375105820974944592")
	nonce := mustDecodeHex(t, "000102030405060708090a0b")
	randomMaterial := append(append([]byte(nil), rawKey...), nonce...)
	path := filepath.Join(t.TempDir(), "golden.diff")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	const vectorSector = int64(0xff)
	const goldenSize = (vectorSector + 1) * diffDataUnitSize
	diff, err := createDiffFile(f, goldenSize, mustDiffEncryption(t, key), bytes.NewReader(randomMaterial))
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := diff.enableDirect(); err != nil {
		t.Fatal(err)
	}
	plaintext := make([]byte, diffDataUnitSize)
	for i := range plaintext {
		plaintext[i] = byte(i)
	}
	vectorOffset := vectorSector * diffDataUnitSize
	if _, err := diff.WriteAt(plaintext, vectorOffset); err != nil {
		t.Fatal(err)
	}
	if err := diff.Sync(); err != nil {
		t.Fatal(err)
	}
	physical, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	const wantXTSFirst32 = "1c3b3a102f770386e4836c99e370cf9bea00803f5e482357a4ae12d414a3e63b"
	if got := hex.EncodeToString(physical[diff.bodyOffset+vectorOffset : diff.bodyOffset+vectorOffset+32]); got != wantXTSFirst32 {
		t.Fatalf("AES-256-XTS vector prefix=%s want=%s", got, wantXTSFirst32)
	}
	gotPlaintext := make([]byte, len(plaintext))
	if _, err := diff.ReadAt(gotPlaintext, vectorOffset); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(gotPlaintext, plaintext) {
		t.Fatal("AES-256-XTS round trip failed")
	}
	const wantHeader = "894b44585453310a0003001000000001000102030405060708090a0b99c93441ce4f17808b7c19cbea6ce2d46dbfb6ee9774d5eeffd85d629605b1ca9f972794d0eb970ee2e820b238361e04757343701d412a11ad16c3c8897b9d8dfb5c2be7321fe65ce23b84aa23d95d6fb670790cb957fb7888d0aa21446da3acb05f196f414565ae25ae09fa87a516184c60bac9886d32bf7592feb3e02e350eb0f4c37d97fe7984fd52532f3d7e6447"
	gotHeader := hex.EncodeToString(physical[:diffPrefixSize+diffHeaderSealedSize])
	if gotHeader != wantHeader {
		t.Fatalf("encrypted diff header=%s want=%s", gotHeader, wantHeader)
	}
	if err := diff.Close(); err != nil {
		t.Fatal(err)
	}

	paths := []string{filepath.Join(t.TempDir(), "a.diff"), filepath.Join(t.TempDir(), "b.diff")}
	files := make([][]byte, len(paths))
	for i, candidate := range paths {
		cow, err := OpenDisk(candidate, nil, DiffInit{CreateSize: cowBlockSize}, WithDiffEncryption(key, false))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cow.WriteAt(bytes.Repeat([]byte{0x55}, cowBlockSize), 0); err != nil {
			t.Fatal(err)
		}
		if err := cow.Close(); err != nil {
			t.Fatal(err)
		}
		files[i], err = os.ReadFile(candidate)
		if err != nil {
			t.Fatal(err)
		}
	}
	if bytes.Equal(files[0][:diffHeaderRegionSize], files[1][:diffHeaderRegionSize]) {
		t.Fatal("independent encrypted diffs reused the same wrapped header/key")
	}
	if bytes.Equal(files[0][diffHeaderRegionSize:], files[1][diffHeaderRegionSize:]) {
		t.Fatal("independent encrypted diffs produced equal body ciphertext")
	}
}

func TestEncryptedBlockCOWArbitraryIOAndShortIO(t *testing.T) {
	const size = 4 * cowBlockSize
	baseData := patternedBytes(size)
	cow, err := OpenDisk(
		filepath.Join(t.TempDir(), "active.diff"),
		&fakeReader{data: baseData},
		DiffInit{CreateSize: size},
		WithDiffEncryption(testDiffKey(0x51), false),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cow.Close()
	want := append([]byte(nil), baseData...)
	updates := []struct {
		offset int64
		body   []byte
	}{
		{offset: 123, body: bytes.Repeat([]byte{0x11}, 257)},
		{offset: 600, body: bytes.Repeat([]byte{0x22}, 99)},
		{offset: cowBlockSize - 100, body: bytes.Repeat([]byte{0x33}, 300)},
		{offset: 2 * cowBlockSize, body: bytes.Repeat([]byte{0x44}, 2*cowBlockSize)},
		{offset: 2*cowBlockSize + 777, body: bytes.Repeat([]byte{0x55}, 513)},
	}
	for _, update := range updates {
		if n, err := cow.WriteAt(update.body, update.offset); err != nil || n != len(update.body) {
			t.Fatalf("WriteAt(%d)=%d err=%v", update.offset, n, err)
		}
		copy(want[update.offset:], update.body)
	}
	for _, read := range []struct {
		offset int64
		length int
	}{{0, 17}, {119, 777}, {cowBlockSize - 333, 999}, {2*cowBlockSize + 511, 4097}} {
		got := make([]byte, read.length)
		if n, err := cow.ReadAt(got, read.offset); err != nil || n != len(got) {
			t.Fatalf("ReadAt(%d)=%d err=%v", read.offset, n, err)
		}
		if !bytes.Equal(got, want[read.offset:read.offset+int64(read.length)]) {
			t.Fatalf("arbitrary read mismatch at %d", read.offset)
		}
	}

	failed, err := OpenDisk(
		filepath.Join(t.TempDir(), "short.diff"),
		&fakeReader{data: baseData[:cowBlockSize]},
		DiffInit{CreateSize: cowBlockSize},
		WithDiffEncryption(testDiffKey(0x52), false),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer failed.Close()
	failed.diff.(*diffFile).bodyIO = shortDiffBodyIO{inner: failed.diff.(*diffFile).bodyIO, shortWrite: true}
	if _, err := failed.WriteAt([]byte("partial"), 17); err != nil {
		t.Fatal(err)
	}
	if !failed.blockDirty(0) {
		t.Fatal("accepted encrypted page was not published")
	}
	if err := failed.Drain(context.Background()); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short encrypted writeback: %v", err)
	}
	if _, err := failed.WriteAt([]byte("retry"), 17); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("failure was not sticky: %v", err)
	}
	// Use a healthy independent file: a fatal cache cannot be reset/reused.
	healthy, err := OpenDisk(filepath.Join(t.TempDir(), "read.diff"), nil, DiffInit{CreateSize: cowBlockSize}, WithDiffEncryption(testDiffKey(0x52), false))
	if err != nil {
		t.Fatal(err)
	}
	defer healthy.Close()
	if _, err := healthy.WriteAt(bytes.Repeat([]byte{0x66}, cowBlockSize), 0); err != nil {
		t.Fatal(err)
	}
	if err := healthy.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	healthy.diff.(*diffFile).bodyIO = shortDiffBodyIO{inner: healthy.diff.(*diffFile).bodyIO, shortRead: true}
	if _, err := healthy.diff.ReadAt(make([]byte, 512), 0); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short encrypted read: %v", err)
	}
}

// Race coverage: encrypted overlapping writes share block initialization state.
func TestRaceEncryptedBlockCOWConcurrentOverlappingWrites(t *testing.T) {
	const blocks = 64
	const size = blocks * cowBlockSize
	baseData := patternedBytes(size)
	cow, err := OpenDisk(
		filepath.Join(t.TempDir(), "active.diff"),
		&fakeReader{data: baseData},
		DiffInit{CreateSize: size},
		WithDiffEncryption(testDiffKey(0x53), false),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cow.Close()

	start := make(chan struct{})
	var wait sync.WaitGroup
	for block := 0; block < blocks; block++ {
		offset := int64(block * cowBlockSize)
		wait.Add(2)
		go func() {
			defer wait.Done()
			<-start
			if _, err := cow.WriteAt(bytes.Repeat([]byte{'x'}, 1024), offset); err != nil {
				t.Errorf("first overlapping write: %v", err)
			}
		}()
		go func() {
			defer wait.Done()
			<-start
			if _, err := cow.WriteAt(bytes.Repeat([]byte{'y'}, 1024), offset+512); err != nil {
				t.Errorf("second overlapping write: %v", err)
			}
		}()
	}
	close(start)
	wait.Wait()

	for block := 0; block < blocks; block++ {
		offset := block * cowBlockSize
		got := make([]byte, cowBlockSize)
		if _, err := cow.ReadAt(got, int64(offset)); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got[:512], bytes.Repeat([]byte{'x'}, 512)) {
			t.Fatalf("block %d lost first writer's non-overlap", block)
		}
		overlap := got[512:1024]
		if !bytes.Equal(overlap, bytes.Repeat([]byte{'x'}, 512)) &&
			!bytes.Equal(overlap, bytes.Repeat([]byte{'y'}, 512)) {
			t.Fatalf("block %d has torn encrypted overlap", block)
		}
		if !bytes.Equal(got[1024:1536], bytes.Repeat([]byte{'y'}, 512)) {
			t.Fatalf("block %d lost second writer's non-overlap", block)
		}
		if !bytes.Equal(got[1536:], baseData[offset+1536:offset+cowBlockSize]) {
			t.Fatalf("block %d lost untouched base tail", block)
		}
	}
}

func TestEncryptedBitmapRebuildSkipsHeaderAndPreservesSparseBlocks(t *testing.T) {
	const size = 6 * cowBlockSize
	path := filepath.Join(t.TempDir(), "active.diff")
	key := testDiffKey(0x54)
	cow, err := OpenDisk(path, nil, DiffInit{CreateSize: size}, WithDiffEncryption(key, false))
	if err != nil {
		t.Fatal(err)
	}
	if cow.DirtyCount() != 0 {
		t.Fatalf("header marked body dirty: %d", cow.DirtyCount())
	}
	for _, block := range []int64{1, 4} {
		if _, err := cow.WriteAt(bytes.Repeat([]byte{byte(block)}, cowBlockSize), block*cowBlockSize); err != nil {
			t.Fatal(err)
		}
	}
	if err := cow.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if reopened.DirtyCount() != 2 || !reopened.blockDirty(1) || !reopened.blockDirty(4) {
		t.Fatalf("rebuilt bitmap dirty=%d block1=%t block4=%t", reopened.DirtyCount(), reopened.blockDirty(1), reopened.blockDirty(4))
	}
	for _, block := range []int64{0, 2, 3, 5} {
		if reopened.blockDirty(block) {
			t.Fatalf("rebuild marked clean block %d dirty", block)
		}
	}
}

func TestFreshEncryptedDiffRejectsPreallocatedBody(t *testing.T) {
	path := filepath.Join(t.TempDir(), "active.diff")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	key := testDiffKey(0x55)
	diff, err := createDiffFile(f, 2*cowBlockSize, mustDiffEncryption(t, key), strings.NewReader(strings.Repeat("k", diffXTSKeySize+diffHeaderNonceSize)))
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer diff.Close()
	if _, err := f.WriteAt([]byte{1}, diff.bodyOffset); err != nil {
		t.Fatal(err)
	}
	if err := diff.validateFreshBodySparse(); err == nil {
		t.Fatal("filesystem body allocation before seed was accepted")
	}
}

func TestDiffTemplateMatrixAndAtomicCommit(t *testing.T) {
	testDiffTemplateMatrixAndAtomicCommit(t, t.TempDir())
}

func TestTmpfsDiffTemplateMatrixAndAtomicCommit(t *testing.T) {
	testDiffTemplateMatrixAndAtomicCommit(t, tmpfsTestDir(t))
}

func testDiffTemplateMatrixAndAtomicCommit(t *testing.T, dir string) {
	const size = 4 * cowBlockSize
	templatePath := filepath.Join(dir, "template.ext4")
	want := make([]byte, size)
	copy(want[cowBlockSize+123:], bytes.Repeat([]byte{0x71}, 257))
	copy(want[3*cowBlockSize:], bytes.Repeat([]byte{0x72}, cowBlockSize))
	writeSparseTemplate(t, templatePath, want, []sparse.Extent{
		{Offset: cowBlockSize + 123, Size: 257},
		{Offset: 3 * cowBlockSize, Size: cowBlockSize},
	})
	originalTemplate, err := os.ReadFile(templatePath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		got, err := os.ReadFile(templatePath)
		if err != nil || !bytes.Equal(got, originalTemplate) {
			t.Fatalf("immutable template changed: %v", err)
		}
	})
	key := testDiffKey(0x61)
	encryption := mustDiffEncryption(t, key)

	openSeeded := func(t *testing.T, name string, required bool) (*Disk, string) {
		t.Helper()
		path := filepath.Join(dir, name)
		var options []DiskOption
		if name != "plain.diff" {
			options = append(options, WithDiffEncryption(key, required))
		}
		cow, err := OpenDisk(path, nil, DiffInit{Template: rawTemplateFactory(templatePath)}, options...)
		if err != nil {
			t.Fatal(err)
		}
		got := make([]byte, size)
		if _, err := cow.ReadAt(got, 0); err != nil {
			_ = cow.Close()
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			_ = cow.Close()
			t.Fatalf("seeded logical content mismatch for %s", name)
		}
		if err := cow.WaitMaterialized(context.Background()); err != nil {
			_ = cow.Close()
			t.Fatalf("wait materialized: %v", err)
		}
		if cow.DirtyCount() != 2 {
			_ = cow.Close()
			t.Fatalf("seeded dirty blocks=%d want=2", cow.DirtyCount())
		}
		return cow, path
	}

	plain, plainPath := openSeeded(t, "plain.diff", false)
	if plain.diff.(*diffFile).encrypted {
		t.Fatal("off produced encrypted target")
	}
	if err := plain.Close(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(plainPath); err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("fresh plaintext diff permissions=%v err=%v", info, err)
	}
	encrypted, encryptedPath := openSeeded(t, "auto.diff", false)
	if !encrypted.diff.(*diffFile).encrypted {
		t.Fatal("auto produced plaintext target")
	}
	if err := encrypted.Close(); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(encryptedPath); err != nil || info.Mode().Perm()&0o077 != 0 {
		t.Fatalf("fresh encrypted diff permissions=%v err=%v", info, err)
	}
	required, _ := openSeeded(t, "required.diff", true)
	if err := required.Close(); err != nil {
		t.Fatal(err)
	}

	baseData := patternedBytes(size)
	layered, err := OpenDisk(filepath.Join(dir, "layered.diff"), &fakeReader{data: baseData},
		DiffInit{Template: rawTemplateFactory(templatePath)}, WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	layeredView := make([]byte, size)
	if _, err := layered.ReadAt(layeredView, 0); err != nil {
		_ = layered.Close()
		t.Fatal(err)
	}
	wantLayered := append([]byte(nil), baseData...)
	copy(wantLayered[cowBlockSize:2*cowBlockSize], want[cowBlockSize:2*cowBlockSize])
	copy(wantLayered[3*cowBlockSize:4*cowBlockSize], want[3*cowBlockSize:4*cowBlockSize])
	if !bytes.Equal(layeredView, wantLayered) {
		_ = layered.Close()
		t.Fatal("template holes did not remain clean base fall-through blocks")
	}
	if err := layered.Close(); err != nil {
		t.Fatal(err)
	}

	existing, err := OpenDisk(plainPath, nil,
		DiffInit{Existing: true, Template: rawTemplateFactory(filepath.Join(dir, "missing-template"))})
	if err != nil {
		t.Fatalf("existing target did not ignore template: %v", err)
	}
	_ = existing.Close()

	collision := filepath.Join(dir, "collision.diff")
	if err := os.WriteFile(collision, []byte("sentinel"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDisk(collision, nil, DiffInit{Template: rawTemplateFactory(templatePath)}, WithDiffEncryption(key, false)); err == nil {
		t.Fatal("fresh initialization replaced an existing final")
	}
	if body, err := os.ReadFile(collision); err != nil || string(body) != "sentinel" {
		t.Fatalf("collision final changed: %q err=%v", body, err)
	}
	if partials, _ := filepath.Glob(filepath.Join(dir, ".collision.diff.*.partial")); len(partials) != 0 {
		t.Fatalf("collision left temporary files: %v", partials)
	}

	empty := filepath.Join(dir, "empty-placeholder.diff")
	if err := os.WriteFile(empty, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if cow, err := OpenDisk(empty, nil, DiffInit{Template: rawTemplateFactory(templatePath)}, WithDiffEncryption(key, false)); !errors.Is(err, unix.EEXIST) {
		if cow != nil {
			_ = cow.Close()
		}
		t.Fatalf("existing empty target accepted: %v", err)
	}
	if info, err := os.Stat(empty); err != nil || info.Size() != 0 {
		t.Fatalf("existing empty target changed: %v %v", info, err)
	}

	seedFailure := filepath.Join(dir, "seed-failure.diff")
	if _, err := initializeFreshDiffFile(seedFailure, size, encryption, failingDiffTemplate{size: size}); err == nil {
		t.Fatal("injected template read failure was accepted")
	}
	if _, err := os.Stat(seedFailure); !os.IsNotExist(err) {
		t.Fatalf("seed failure modified final target: %v", err)
	}
	if partials, _ := filepath.Glob(filepath.Join(dir, ".seed-failure.diff.*.partial")); len(partials) != 0 {
		t.Fatalf("seed failure left temporary files: %v", partials)
	}
}

func TestValidateDiffExt4UsesLogicalPlaintextAndBaseFallback(t *testing.T) {
	testValidateDiffExt4UsesLogicalPlaintextAndBaseFallback(t, t.TempDir())
}

func TestTmpfsValidateDiffExt4UsesLogicalPlaintextAndBaseFallback(t *testing.T) {
	testValidateDiffExt4UsesLogicalPlaintextAndBaseFallback(t, tmpfsTestDir(t))
}

func testValidateDiffExt4UsesLogicalPlaintextAndBaseFallback(t *testing.T, dir string) {
	const size = 2 * cowBlockSize
	ctx := context.Background()
	ext4 := make([]byte, size)
	ext4[ext4MagicOffset], ext4[ext4MagicOffset+1] = 0x53, 0xef
	plainPath := filepath.Join(dir, "plain.ext4")
	writeSparseTemplate(t, plainPath, ext4, []sparse.Extent{{Offset: 1024, Size: 1024}})

	if err := validateTestRawTemplateExt4(ctx, plainPath, nil); err != nil {
		t.Fatalf("validate plaintext template: %v", err)
	}
	activePlain := filepath.Join(dir, "plain-active.diff")
	writeSparseWorkFile(t, activePlain, ext4, []sparse.Extent{{Offset: 1024, Size: 1024}})
	if err := ValidateExistingDiffExt4(ctx, activePlain, nil,
		WithDiffEncryption(testDiffKey(0x81), true)); !errors.Is(err, ErrDiffPlaintextForbidden) {
		t.Fatalf("required policy error = %v, want ErrDiffPlaintextForbidden", err)
	}

	key := testDiffKey(0x82)
	encryptedPath := filepath.Join(dir, "encrypted.diff")
	cow, err := OpenDisk(encryptedPath, nil,
		DiffInit{Template: rawTemplateFactory(plainPath)}, WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
	if err := ValidateExistingDiffExt4(ctx, encryptedPath, nil,
		WithDiffEncryption(key, true)); err != nil {
		t.Fatalf("validate encrypted active diff: %v", err)
	}

	holeTemplate := filepath.Join(dir, "upper-delta")
	upper := make([]byte, size)
	upper[cowBlockSize] = 0x7a
	writeSparseTemplate(t, holeTemplate, upper,
		[]sparse.Extent{{Offset: cowBlockSize, Size: 1}})
	if err := validateTestRawTemplateExt4(ctx, holeTemplate, &fakeReader{data: ext4}); err != nil {
		t.Fatalf("validate template with base fallback: %v", err)
	}

	invalidPath := filepath.Join(dir, "invalid")
	writeSparseWorkFile(t, invalidPath, make([]byte, size), nil)
	if err := ValidateExistingDiffExt4(ctx, invalidPath, nil); err == nil ||
		!strings.Contains(err.Error(), "formatted ext4") {
		t.Fatalf("invalid filesystem error = %v", err)
	}
}

func TestConcurrentInitializationDoesNotReplaceWinner(t *testing.T) {
	const size = 2 * cowBlockSize
	dir := t.TempDir()
	path := filepath.Join(dir, "active.diff")
	template := filepath.Join(dir, "template.ext4")
	want := patternedBytes(size)
	writeSparseTemplate(t, template, want, []sparse.Extent{{Offset: 0, Size: size}})
	key := testDiffKey(0x62)

	const creators = 16
	start := make(chan struct{})
	results := make(chan error, creators)
	var wait sync.WaitGroup
	for range creators {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			cow, err := OpenDisk(path, nil, DiffInit{Template: rawTemplateFactory(template)}, WithDiffEncryption(key, true))
			if cow != nil {
				err = errors.Join(err, cow.Close())
			}
			results <- err
		}()
	}
	close(start)
	wait.Wait()
	close(results)
	winners := 0
	for err := range results {
		if err == nil {
			winners++
			continue
		}
		if !errors.Is(err, unix.EEXIST) {
			t.Fatalf("competing creator error=%v, want EEXIST", err)
		}
	}
	if winners != 1 {
		t.Fatalf("successful creators=%d want=1", winners)
	}

	reopened, err := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, true))
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	got := make([]byte, size)
	if _, err := reopened.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("winning atomic initialization was replaced or corrupted")
	}
	if partials, _ := filepath.Glob(filepath.Join(dir, ".active.diff.*.partial")); len(partials) != 0 {
		t.Fatalf("competing creators left temporary files: %v", partials)
	}
}

func TestEncryptedSnapshotViewIsDecryptedUpperOnly(t *testing.T) {
	const size = 4 * cowBlockSize
	baseData := patternedBytes(size)
	cow, err := OpenDisk(
		filepath.Join(t.TempDir(), "active.diff"),
		&fakeReader{data: baseData},
		DiffInit{CreateSize: size},
		WithDiffEncryption(testDiffKey(0x71), true),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cow.Close()
	payload := bytes.Repeat([]byte{0x7a}, 512)
	if _, err := cow.WriteAt(payload, cowBlockSize+512); err != nil {
		t.Fatal(err)
	}
	view, holes, err := cow.SnapshotView()
	if err != nil {
		t.Fatal(err)
	}
	wantHoles := []sparse.Extent{{Offset: 0, Size: cowBlockSize}, {Offset: 2 * cowBlockSize, Size: 2 * cowBlockSize}}
	if fmt.Sprint(holes) != fmt.Sprint(wantHoles) {
		t.Fatalf("holes=%v want=%v", holes, wantHoles)
	}
	got := make([]byte, size)
	if _, err := io.ReadFull(view, got); err != nil {
		t.Fatal(err)
	}
	want := make([]byte, size)
	copy(want[cowBlockSize:2*cowBlockSize], baseData[cowBlockSize:2*cowBlockSize])
	copy(want[cowBlockSize+512:], payload)
	if !bytes.Equal(got, want) {
		t.Fatal("encrypted SnapshotView exposed ciphertext/base or lost dirty plaintext")
	}
}

type shortDiffBodyIO struct {
	inner                 diffBodyIO
	shortRead, shortWrite bool
}

type failingDiffTemplate struct{ size uint64 }

func (s failingDiffTemplate) Size() uint64 { return s.size }
func (s failingDiffTemplate) RunAt(offset, limit uint64) (sparse.Run, error) {
	if offset >= s.size {
		return nil, io.EOF
	}
	end := offset + limit
	if end < offset || end > s.size {
		end = s.size
	}
	return failingDiffRun{source: s, offset: offset, end: end}, nil
}
func (failingDiffTemplate) ReadAt(context.Context, []byte, uint64) (int, error) {
	return 0, readerr.Mark(errors.New("injected template read failure"), false)
}
func (failingDiffTemplate) Close() error { return nil }

type failingDiffRun struct {
	source failingDiffTemplate
	offset uint64
	end    uint64
}

func (r failingDiffRun) Offset() uint64     { return r.offset }
func (r failingDiffRun) End() uint64        { return r.end }
func (failingDiffRun) Kind() sparse.RunKind { return sparse.Data }
func (r failingDiffRun) ReadAt(ctx context.Context, buf []byte, innerOffset uint64) (int, error) {
	if innerOffset > r.end-r.offset || uint64(len(buf)) > r.end-r.offset-innerOffset {
		return 0, errors.New("run read out of bounds")
	}
	return r.source.ReadAt(ctx, buf, r.offset+innerOffset)
}

func (s shortDiffBodyIO) ReadAt(buf []byte, offset int64) (int, error) {
	if !s.shortRead || len(buf) == 0 {
		return s.inner.ReadAt(buf, offset)
	}
	n, err := s.inner.ReadAt(buf, offset)
	if err != nil {
		return n, err
	}
	return n - 1, nil
}

func (s shortDiffBodyIO) WriteAt(buf []byte, offset int64) (int, error) {
	if !s.shortWrite || len(buf) == 0 {
		return s.inner.WriteAt(buf, offset)
	}
	n, err := s.inner.WriteAt(buf, offset)
	if err != nil {
		return n, err
	}
	return n - 1, nil
}

func testDiffKey(first byte) [32]byte {
	var key [32]byte
	key[0] = first
	return key
}

func mustDiffEncryption(t *testing.T, key [32]byte) *diffEncryption {
	t.Helper()
	encryption, err := newDiffEncryption(key)
	if err != nil {
		t.Fatal(err)
	}
	return encryption
}

func mutateDiffBytes(t *testing.T, path string, mutate func([]byte)) {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	mutate(body)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
}

func rewrapDiffHeader(t *testing.T, path string, key [32]byte, mutate func([]byte)) {
	t.Helper()
	encryption := mustDiffEncryption(t, key)
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	region := make([]byte, diffHeaderRegionSize)
	if err := readFullAt(f, region, 0); err != nil {
		t.Fatal(err)
	}
	prefix := append([]byte(nil), region[:diffPrefixSize]...)
	nonceEnd := diffPrefixSize + diffHeaderNonceSize
	wrapperEnd := diffPrefixSize + diffHeaderSealedSize
	header, err := encryption.header.Open(
		nil,
		region[diffPrefixSize:nonceEnd],
		region[nonceEnd:wrapperEnd],
		diffHeaderAAD(prefix),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer clear(header)
	mutate(header)
	clear(region)
	copy(region, prefix)
	if _, err := io.ReadFull(cryptorand.Reader, region[diffPrefixSize:nonceEnd]); err != nil {
		t.Fatal(err)
	}
	encryption.header.Seal(
		region[nonceEnd:nonceEnd],
		region[diffPrefixSize:nonceEnd],
		header,
		diffHeaderAAD(prefix),
	)
	sealSinglePresence(region)
	if err := writeFullAt(f, region, 0); err != nil {
		t.Fatal(err)
	}
}

func writeSparseTemplate(t *testing.T, path string, logical []byte, data []sparse.Extent) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(len(logical))); err != nil {
		t.Fatal(err)
	}
	for _, extent := range data {
		start := int(extent.Offset)
		end := start + int(extent.Size)
		if _, err := f.WriteAt(logical[start:end], int64(start)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func writeSparseWorkFile(t *testing.T, path string, logical []byte, data []sparse.Extent) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := createDiffFile(f, int64(len(logical)), nil, nil)
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	defer d.Close()
	if err := d.enableDirect(); err != nil {
		t.Fatal(err)
	}
	for _, extent := range data {
		start := int(extent.Offset)
		end := start + int(extent.Size)
		if _, err := d.WriteAt(logical[start:end], int64(start)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}

func mustDecodeHex(t *testing.T, value string) []byte {
	t.Helper()
	decoded, err := hex.DecodeString(value)
	if err != nil {
		t.Fatal(err)
	}
	return decoded
}

func binaryPutUint16(target []byte, value uint16) {
	target[0] = byte(value >> 8)
	target[1] = byte(value)
}

func TestDiffReadErrorsDoNotExposeKeyMaterial(t *testing.T) {
	key := testDiffKey(0x81)
	path := filepath.Join(t.TempDir(), "active.diff")
	cow, err := OpenDisk(path, nil, DiffInit{CreateSize: cowBlockSize}, WithDiffEncryption(key, false))
	if err != nil {
		t.Fatal(err)
	}
	_ = cow.Close()
	body, _ := os.ReadFile(path)
	body[diffPrefixSize+1] ^= 1
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, false))
	if err == nil {
		t.Fatal("tampered header was accepted")
	}
	message := err.Error()
	if strings.Contains(message, hex.EncodeToString(body[diffPrefixSize:diffPrefixSize+32])) {
		t.Fatalf("error exposed wrapped key material: %v", err)
	}
}

func FuzzEncryptedDiffHeader(f *testing.F) {
	key := testDiffKey(0x91)
	seedPath := filepath.Join(f.TempDir(), "seed.diff")
	seed, err := OpenDisk(seedPath, nil, DiffInit{CreateSize: cowBlockSize}, WithDiffEncryption(key, false))
	if err != nil {
		f.Fatal(err)
	}
	if err := seed.Close(); err != nil {
		f.Fatal(err)
	}
	valid, err := os.ReadFile(seedPath)
	if err != nil {
		f.Fatal(err)
	}
	f.Add([]byte{})
	f.Add([]byte{0, 1})
	f.Add([]byte{8, 0xff, 15, 1})
	f.Add([]byte{byte(diffPrefixSize + 7), 0x80})
	f.Fuzz(func(t *testing.T, mutations []byte) {
		if len(mutations) > 4096 {
			t.Skip()
		}
		body := append([]byte(nil), valid...)
		for i := 0; i+1 < len(mutations); i += 2 {
			position := int(mutations[i])
			body[position%len(body)] ^= mutations[i+1]
		}
		path := filepath.Join(t.TempDir(), "mutated.diff")
		if err := os.WriteFile(path, body, 0o644); err != nil {
			t.Fatal(err)
		}
		cow, _ := OpenDisk(path, nil, DiffInit{Existing: true}, WithDiffEncryption(key, false))
		if cow != nil {
			_ = cow.Close()
		}
	})
}

func TestAsyncTemplatePublishesSelfContainedDiff(t *testing.T) {
	const size = 8 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	want := patternedBytes(size)
	writeSparseTemplate(t, templatePath, want, []sparse.Extent{{Offset: 0, Size: size}})

	cow, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, size)
	if _, err := cow.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("transient template fallback mismatch")
	}
	if err := cow.WaitMaterialized(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(finalPath); err != nil {
		t.Fatalf("final diff not published: %v", err)
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(templatePath); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenDisk(finalPath, nil, DiffInit{Existing: true})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	clear(got)
	if _, err := reopened.ReadAt(got, 0); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("published diff depends on removed template")
	}
}

func TestAsyncTemplateForegroundWriteWins(t *testing.T) {
	const size = 32 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	want := bytes.Repeat([]byte{0x31}, size)
	writeSparseTemplate(t, templatePath, want, []sparse.Extent{{Offset: 0, Size: size}})

	cow, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}
	override := bytes.Repeat([]byte{0xa7}, cowBlockSize)
	if _, err := cow.WriteAt(override, 7*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	if err := cow.WaitMaterialized(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, cowBlockSize)
	if _, err := cow.ReadAt(got, 7*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, override) {
		t.Fatal("materializer overwrote foreground write")
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotViewWaitsForTemplateMaterialization(t *testing.T) {
	const size = 16 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	want := patternedBytes(size)
	writeSparseTemplate(t, templatePath, want, []sparse.Extent{{Offset: 0, Size: size}})

	cow, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}
	defer cow.Close()
	view, holes, err := cow.SnapshotView()
	if err != nil {
		t.Fatal(err)
	}
	if len(holes) != 0 {
		t.Fatalf("materialized full template has holes: %v", holes)
	}
	got, err := io.ReadAll(view)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("snapshot view mismatch")
	}
	if _, err := os.Stat(finalPath); err != nil {
		t.Fatalf("snapshot returned before final publication: %v", err)
	}
}

func TestAsyncTemplateMaterializationFailureIsFatalAndUnpublished(t *testing.T) {
	const size = 4 * cowBlockSize
	dir := t.TempDir()
	finalPath := filepath.Join(dir, "active.diff")

	fresh, err := createFreshDiffFile(finalPath, DiffInit{CreateSize: size}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fresh.template = failingDiffTemplate{size: size}
	cow := &Disk{
		diff:             fresh.diff,
		size:             size,
		bitmap:           make([]uint64, 1),
		blockMu:          make([]sync.RWMutex, cowLockStripes),
		blockSize:        cowBlockSize,
		materialDone:     make(chan struct{}),
		materialTemplate: fresh.template,
		materialFresh:    fresh,
	}
	cow.lifeCtx, cow.cancel = context.WithCancel(context.Background())
	cow.cache, err = NewCache(DefaultCacheSize, DefaultMaxDirtySize)
	if err != nil {
		t.Fatal(err)
	}
	cow.ownCache = true
	if err := cow.cache.attach(cow); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(cow.lifeCtx)
	cow.materialCancel = cancel
	reported := make(chan error, 1)
	cow.SetFatalHandler(func(cause error) {
		// A reporter may inspect the completed result synchronously.
		select {
		case <-cow.materialDone:
		default:
			reported <- errors.New("fatal callback preceded materialization completion")
			return
		}
		if err := cow.WaitMaterialized(context.Background()); !errors.Is(err, cause) {
			reported <- fmt.Errorf("fatal callback materialization error = %v, want %v", err, cause)
			return
		}
		reported <- nil
	})
	go cow.runMaterializer(ctx)

	if err := cow.WaitMaterialized(context.Background()); err == nil {
		t.Fatal("materialization failure was not reported")
	}
	if err := cow.Err(); err == nil {
		t.Fatal("materialization failure was not latched into COW health")
	}
	if _, err := os.Stat(finalPath); !os.IsNotExist(err) {
		t.Fatalf("failed materialization published final path: %v", err)
	}
	if partials, _ := filepath.Glob(filepath.Join(dir, ".active.diff.*.partial")); len(partials) != 1 {
		t.Fatalf("failed owner lost its private file before Close: %v", partials)
	}
	if err := awaitError(t, reported); err != nil {
		t.Fatal(err)
	}
	_ = cow.Close()
	if partials, _ := filepath.Glob(filepath.Join(dir, ".active.diff.*.partial")); len(partials) != 0 {
		t.Fatalf("Close retained failed private files: %v", partials)
	}
}

func TestAsyncTemplateDiscardDoesNotReintroduceTemplateBlock(t *testing.T) {
	const size = 130 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	template := bytes.Repeat([]byte{0x4d}, size)
	writeSparseTemplate(t, templatePath, template, []sparse.Extent{{Offset: 0, Size: size}})
	base := bytes.Repeat([]byte{0x2b}, size)

	cow, err := OpenDisk(finalPath, &fakeReader{data: base}, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}
	const blk = int64(1)
	const discarded = 128 * cowBlockSize
	if err := cow.Discard(blk*cowBlockSize, discarded); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, discarded)
	if _, err := cow.ReadAt(got, blk*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	if !allZero(got) {
		t.Fatal("discarded block still fell through to template")
	}
	if err := cow.WaitMaterialized(context.Background()); err != nil {
		t.Fatal(err)
	}
	clear(got)
	if _, err := cow.ReadAt(got, blk*cowBlockSize); err != nil {
		t.Fatal(err)
	}
	if !allZero(got) {
		t.Fatal("materializer reintroduced discarded template block")
	}
	if err := cow.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestAsyncTemplateEphemeralCloseCancelsWithoutFatal(t *testing.T) {
	const size = 128 << 20
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	f, err := initializeFreshDiffFile(templatePath, size, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	block := bytes.Repeat([]byte{0x33}, cowBlockSize)
	for off := int64(0); off < size; off += 1 << 20 {
		if _, err := f.WriteAt(block, off); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	cow, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)}, WithDiscardOnClose())
	if err != nil {
		t.Fatal(err)
	}
	if err := cow.Close(); err != nil {
		t.Fatalf("ephemeral close: %v", err)
	}
	if _, err := os.Stat(finalPath); err == nil {
		// Completion may race and legitimately publish before Close can cancel.
		_ = os.Remove(finalPath)
	} else if !os.IsNotExist(err) {
		t.Fatal(err)
	}
	if partials, _ := filepath.Glob(filepath.Join(dir, ".active.diff.*.partial")); len(partials) != 0 {
		t.Fatalf("ephemeral close left partials: %v", partials)
	}
}

func TestAsyncTemplateConcurrentFreshOpenClaimsDestination(t *testing.T) {
	const size = 64 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	writeSparseTemplate(t, templatePath, bytes.Repeat([]byte{0x51}, size), []sparse.Extent{{Offset: 0, Size: size}})

	first, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()

	if _, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)}); !errors.Is(err, unix.EEXIST) {
		t.Fatalf("competing fresh open error=%v, want EEXIST", err)
	}
}

// gatedMaterialRun establishes a test-owned barrier before template copying
// takes frontend stripes. It does not change the production materializer.
type gatedMaterialRun struct {
	TemplateSource
	gate *workerGate
}

func (s *gatedMaterialRun) RunAt(off, limit uint64) (sparse.Run, error) {
	s.gate.wait()
	return s.TemplateSource.RunAt(off, limit)
}

func TestAsyncTemplateReadyDoesNotWaitForDirtyCacheDrain(t *testing.T) {
	const size = 64 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	writeSparseTemplate(t, templatePath, bytes.Repeat([]byte{0x62}, size), []sparse.Extent{{Offset: 0, Size: size}})

	gate := newWorkerGate()
	cache := testCache(t, 8, 8, cacheHooks{beforeWrite: func([]*cachePage) error {
		gate.wait()
		return nil
	}})
	// OpenDisk may legally publish the small template before our first write.
	// Construct the same fresh disk with a test-only source barrier, so dirty
	// writeback is definitely pending when template materialization completes.
	fresh, err := createFreshDiffFile(finalPath, DiffInit{Template: rawTemplateFactory(templatePath)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	materialGate := newWorkerGate()
	fresh.template = &gatedMaterialRun{TemplateSource: fresh.template, gate: materialGate}
	cow, err := attachDisk(fresh.diff, fresh, make([]uint64, (size/cowBlockSize+63)/64), nil, diskOptions{cache: cache})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		materialGate.open()
		gate.open()
		_ = cow.Close()
	}()
	awaitSignal(t, materialGate.entered)

	if _, err := cow.WriteAt(bytes.Repeat([]byte{0xa3}, cowBlockSize), 0); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, gate.entered)
	materialGate.open()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cow.WaitMaterialReady(ctx); err != nil {
		t.Fatalf("template readiness waited for dirty cache drain: %v", err)
	}

	done := make(chan error, 1)
	go func() { done <- cow.WaitMaterialized(context.Background()) }()
	select {
	case err := <-done:
		t.Fatalf("full materialization completed before dirty writeback was released: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	gate.open()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAsyncTemplateFailureReleasesDestinationClaim(t *testing.T) {
	const size = 4 * cowBlockSize
	dir := t.TempDir()
	finalPath := filepath.Join(dir, "active.diff")

	fresh, err := createFreshDiffFile(finalPath, DiffInit{CreateSize: size}, nil)
	if err != nil {
		t.Fatal(err)
	}
	fresh.template = failingDiffTemplate{size: size}
	cow := &Disk{
		diff: fresh.diff, size: size, bitmap: make([]uint64, 1),
		blockMu: make([]sync.RWMutex, cowLockStripes), blockSize: cowBlockSize,
		materialReady: make(chan struct{}), materialDone: make(chan struct{}),
		materialTemplate: fresh.template, materialFresh: fresh,
	}
	cow.lifeCtx, cow.cancel = context.WithCancel(context.Background())
	cow.cache, err = NewCache(DefaultCacheSize, DefaultMaxDirtySize)
	if err != nil {
		t.Fatal(err)
	}
	cow.ownCache = true
	if err := cow.cache.attach(cow); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(cow.lifeCtx)
	cow.materialCancel = cancel
	go cow.runMaterializer(ctx)
	if err := cow.WaitMaterialized(context.Background()); err == nil {
		t.Fatal("materialization failure not reported")
	}
	_ = cow.Close()

	retry, err := createFreshDiffFile(finalPath, DiffInit{CreateSize: size}, nil)
	if err != nil {
		t.Fatalf("destination claim remained after failure: %v", err)
	}
	if err := retry.abort(); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestAsyncTemplateRetainedCloseStopsAdmissionBeforePublishWait(t *testing.T) {
	const size = 64 * cowBlockSize
	dir := t.TempDir()
	templatePath := filepath.Join(dir, "template.ext4")
	finalPath := filepath.Join(dir, "active.diff")
	writeSparseTemplate(t, templatePath, bytes.Repeat([]byte{0x71}, size), []sparse.Extent{{Offset: 0, Size: size}})

	cow, err := OpenDisk(finalPath, nil, DiffInit{Template: rawTemplateFactory(templatePath)})
	if err != nil {
		t.Fatal(err)
	}

	// Hold one accepted frontend operation across Close's admission barrier.
	cow.opMu.RLock()
	closeDone := make(chan error, 1)
	go func() { closeDone <- cow.Close() }()

	deadline := time.Now().Add(5 * time.Second)
	for cow.lifeCtx.Err() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if cow.lifeCtx.Err() == nil {
		t.Fatal("Close did not stop frontend admission")
	}
	beginDone := make(chan error, 1)
	go func() {
		_, end, err := cow.begin(context.Background())
		if err == nil {
			cow.end(end)
		}
		beginDone <- err
	}()
	select {
	case err := <-beginDone:
		if err == nil {
			t.Fatal("new frontend operation admitted after Close started")
		}
	case <-time.After(20 * time.Millisecond):
		// Close owns the pending writer slot; new readers are correctly blocked.
	}
	cow.opMu.RUnlock()
	if err := <-beginDone; err == nil {
		t.Fatal("new frontend operation admitted after Close barrier")
	}

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("retained Close did not finish publication")
	}
	if _, err := os.Stat(finalPath); err != nil {
		t.Fatalf("retained diff was not published: %v", err)
	}
}

// A guest may issue fsync while it still owns the initialization barrier.
// Only a complete, successfully mounted writer can occupy the final path.
func TestTemplatePublicationBarrier(t *testing.T) {
	for _, versioned := range []bool{false, true} {
		t.Run(fmt.Sprintf("versioned=%t", versioned), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			dir := t.TempDir()
			path := filepath.Join(dir, "active.diff")
			template := filepath.Join(dir, "source")
			if err := os.WriteFile(template, bytes.Repeat([]byte{0x42}, 4*cowBlockSize), 0600); err != nil {
				t.Fatal(err)
			}
			var opts []DiskOption
			if versioned {
				opts = append(opts, WithCheckpoint("id", "base"))
			}
			for _, commit := range []bool{false, true} {
				ready := make(chan struct{})
				d, err := OpenDisk(path, nil, DiffInit{Template: rawTemplateFactory(template)}, append(opts, WithTemplatePublication(ready))...)
				if err != nil {
					t.Fatal(err)
				}
				defer d.Close()
				if err = d.WaitMaterialReady(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = d.WriteAt([]byte("initialized"), 0); err != nil {
					t.Fatal(err)
				}
				if err = d.Drain(ctx); err != nil {
					t.Fatal(err)
				}
				if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("premature publication: %v", err)
				}
				if commit {
					close(ready)
					if err = d.WaitMaterialized(ctx); err != nil {
						t.Fatal(err)
					}
				}
				if err = d.Close(); err != nil {
					t.Fatal(err)
				}
				if !commit {
					if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("abandoned writer visible: %v", err)
					}
				}
			}
			d, err := OpenDisk(path, nil, DiffInit{Existing: true}, opts...)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			b := make([]byte, len("initialized"))
			if _, err = d.ReadAt(b, 0); err != nil || string(b) != "initialized" {
				t.Fatalf("read %q: %v", b, err)
			}
		})
	}
}
