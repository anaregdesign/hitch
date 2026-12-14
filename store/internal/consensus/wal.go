package consensus

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

// One sequential writer per stripe. Frame payloads are immutable. The active
// segment has a small, separately checksummed end position. Only this position
// selects bytes for recovery. An ambiguous end or any damaged selected byte
// fails closed. A validated unselected suffix is safe to overwrite.
const (
	walHeader        = 4096
	walMagic         = "HITCHWAL"
	rootMagic        = "HITCHSET"
	walRoot          = "SEGMENTS"
	segmentPrefix    = "segment-"
	segmentTarget    = 16 << 20
	maxFrameBytes    = 64 << 20
	frameHeader      = 4 + sha256.Size
	opHeader         = 7
	maxJournalRecord = 8 << 20
)

var errMissingRow = errors.New("Raft journal row missing")

type location struct {
	segment uint64
	offset  int64
	length  int
	sum     [sha256.Size]byte
}

type walLog struct {
	mu           sync.RWMutex
	dir          *os.File
	active       *os.File
	id           [16]byte
	first, last  uint64
	end          int64
	total, live  int64
	rows         map[string]location
	segmentLive  map[uint64]int
	segmentBytes int64
	frameBytes   int
	failed       error
}

// Both selectors are fixed-size, with a directory nonce to prevent splicing
// an unrelated physical segment into an otherwise contiguous sequence.
func (w *walLog) selector(magic string, a, b uint64) []byte {
	buf := make([]byte, 0, 72)
	buf = append(buf, magic...)
	buf = append(buf, w.id[:]...)
	buf = binary.BigEndian.AppendUint64(buf, a)
	buf = binary.BigEndian.AppendUint64(buf, b)
	digest := sha256.Sum256(buf)
	return append(buf, digest[:]...)
}

func (w *walLog) path(index uint64) string {
	return filepath.Join(w.dir.Name(), segmentPrefix+strconv.FormatUint(index, 10))
}

func openWAL(ctx context.Context, path string, existing bool) (_ *walLog, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	fresh := false
	if st, err := os.Lstat(path); err == nil {
		if !st.IsDir() {
			return nil, errors.New("unsupported Raft journal path")
		}
	} else if existing || !errors.Is(err, os.ErrNotExist) {
		return nil, err
	} else {
		if err := os.Mkdir(path, 0700); err != nil {
			return nil, err
		}
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			return nil, err
		}
		fresh = true
	}
	dir, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	w := &walLog{
		dir:          dir,
		rows:         make(map[string]location),
		segmentLive:  make(map[uint64]int),
		segmentBytes: segmentTarget,
		frameBytes:   maxFrameBytes,
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, w.Close())
		}
	}()
	if err := syscall.Flock(int(dir.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("lock Raft journal: %w", err)
	}
	if fresh {
		if _, err := rand.Read(w.id[:]); err != nil {
			return nil, err
		}
		w.first = 1
		if err := w.rotate(); err != nil {
			return nil, err
		}
		return w, nil
	}
	if err := w.recover(ctx); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *walLog) recover(ctx context.Context) error {
	root, err := os.Open(filepath.Join(w.dir.Name(), walRoot))
	if err != nil {
		return fmt.Errorf("missing or unsupported Raft journal layout: %w", err)
	}
	var buf [73]byte
	n, err := io.ReadFull(root, buf[:])
	if err != io.ErrUnexpectedEOF || n != 72 {
		return errors.Join(errors.New("invalid journal selector length"), root.Close())
	}
	if err := root.Close(); err != nil {
		return err
	}
	copy(w.id[:], buf[8:24])
	w.first, w.last = binary.BigEndian.Uint64(buf[24:]), binary.BigEndian.Uint64(buf[32:])
	if w.first == 0 || w.first > w.last || w.last == ^uint64(0) || !bytes.Equal(buf[:72], w.selector(rootMagic, w.first, w.last)) {
		return errors.New("invalid journal selector")
	}
	files, err := os.ReadDir(w.dir.Name())
	if err != nil {
		return err
	}
	if w.last-w.first >= uint64(len(files)) {
		return errors.New("missing Raft journal segments")
	}
	var obsolete []string
	for _, file := range files {
		if !file.Type().IsRegular() {
			return errors.New("non-regular file in Raft journal")
		}
		name := file.Name()
		if name == walRoot {
			continue
		}
		if strings.HasPrefix(name, ".segments-") {
			obsolete = append(obsolete, filepath.Join(w.dir.Name(), name))
			continue
		}
		index, err := strconv.ParseUint(strings.TrimPrefix(name, segmentPrefix), 10, 64)
		if err != nil || index == 0 || filepath.Base(w.path(index)) != name {
			return fmt.Errorf("unrecognized file in Raft journal %q", name)
		}
		if index < w.first || index > w.last {
			obsolete = append(obsolete, w.path(index))
		}
	}
	for i := w.first; i <= w.last; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		f, err := os.OpenFile(w.path(i), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		end, err := w.readSegment(ctx, f, i, w.indexFrame)
		if err != nil {
			return errors.Join(fmt.Errorf("recover segment %d: %w", i, err), f.Close())
		}
		w.total += end - walHeader
		if i == w.last {
			w.active, w.end = f, end
		} else if err := f.Close(); err != nil {
			return err
		}
	}
	// Re-establish the selected boundary after an uncertain sync before
	// accepting work, or removing any predecessor from a selector change.
	if err := w.active.Sync(); err != nil {
		return err
	}
	if err := w.dir.Sync(); err != nil {
		return err
	}
	for _, path := range obsolete {
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

func (w *walLog) readSegment(ctx context.Context, f *os.File, index uint64, visit func(uint64, int64, []byte) error) (int64, error) {
	var header [72]byte
	if _, err := f.ReadAt(header[:], 0); err != nil {
		return 0, err
	}
	end := int64(binary.BigEndian.Uint64(header[32:]))
	if end < walHeader || end > walHeader+maxFrameBytes || !bytes.Equal(header[:], w.selector(walMagic, index, uint64(end))) {
		return 0, errors.New("invalid Raft journal segment boundary")
	}
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if st.Size() < end || index != w.last && st.Size() != end {
		return 0, errors.New("inconsistent Raft journal segment length")
	}
	if visit == nil && index < w.last {
		// No live rows remain. Validate the boundary only.
		return end, nil
	}
	data := make([]byte, end-walHeader)
	if _, err = f.ReadAt(data, walHeader); err != nil {
		return 0, err
	}
	for offset := int64(walHeader); len(data) > 0; {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		if len(data) < frameHeader {
			return 0, errors.New("short Raft journal frame")
		}
		length := int(binary.BigEndian.Uint32(data))
		if length <= frameHeader || length > len(data) {
			return 0, errors.New("invalid Raft journal frame length")
		}
		frame := data[:length]
		sum := sha256.Sum256(frame[frameHeader:])
		if !bytes.Equal(frame[4:frameHeader], sum[:]) {
			return 0, errors.New("damaged Raft journal frame")
		}
		if err := visit(index, offset, frame); err != nil {
			return 0, err
		}
		data = data[length:]
		offset += int64(length)
	}
	if st.Size() > end {
		if err := f.Truncate(end); err != nil {
			return 0, err
		}
	}
	return end, nil
}

func (w *walLog) publish(first, last uint64) error {
	stage, err := os.CreateTemp(w.dir.Name(), ".segments-")
	if err != nil {
		return err
	}
	defer os.Remove(stage.Name())
	_, err = stage.Write(w.selector(rootMagic, first, last))
	if err == nil {
		err = stage.Sync()
	}
	if err = errors.Join(err, stage.Close()); err != nil {
		return err
	}
	if err = os.Rename(stage.Name(), filepath.Join(w.dir.Name(), walRoot)); err != nil {
		return err
	}
	return w.dir.Sync()
}

func (w *walLog) rotate() error {
	next := w.last + 1
	if next == 0 || next == ^uint64(0) {
		return errors.New("exhausted Raft journal segments")
	}
	f, err := os.OpenFile(w.path(next), os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	var header [walHeader]byte
	copy(header[:], w.selector(walMagic, next, walHeader))
	_, err = f.Write(header[:])
	if err == nil {
		err = f.Sync()
	}
	if err == nil {
		err = w.dir.Sync()
	}
	if err == nil {
		err = w.publish(w.first, next)
	}
	if err != nil {
		return errors.Join(err, f.Close())
	}
	old := w.active
	w.active, w.end, w.last = f, walHeader, next
	if old != nil {
		return old.Close()
	}
	return nil
}

func (w *walLog) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dir == nil {
		return nil
	}
	var err error
	if w.active != nil {
		err = w.active.Close()
	}
	err = errors.Join(err, w.dir.Close())
	w.dir, w.active = nil, nil
	return err
}

func (w *walLog) hasPrefix(prefix []byte) bool {
	w.mu.RLock()
	defer w.mu.RUnlock()
	for key := range w.rows {
		if strings.HasPrefix(key, string(prefix)) {
			return true
		}
	}
	return false
}

func (w *walLog) Get(key []byte) ([]byte, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.failed != nil {
		return nil, w.failed
	}
	if w.dir == nil {
		return nil, ErrClosed
	}
	pos, ok := w.rows[string(key)]
	if !ok {
		return nil, errMissingRow
	}
	f := w.active
	if pos.segment != w.last {
		var err error
		f, err = os.Open(w.path(pos.segment))
		if err != nil {
			return nil, err
		}
		defer f.Close()
	}
	value := make([]byte, pos.length)
	if _, err := f.ReadAt(value, pos.offset); err != nil {
		return nil, err
	}
	if sha256.Sum256(value) != pos.sum {
		return nil, errors.New("damaged Raft journal value")
	}
	return value, nil
}

const (
	walPut byte = iota
	walRemove
	walTrim
)

func addJournalOps(frame *[]byte, ops []journalOp, limit int) error {
	length := len(*frame)
	for _, op := range ops {
		if len(op.key) == 0 || len(op.key) > 65535 || len(op.value) > maxJournalRecord {
			return errors.New("invalid Raft journal operation size")
		}
		if op.through != 0 && (len(op.key) < 9 || op.key[len(op.key)-9] != 1 || binary.BigEndian.Uint64(op.key[len(op.key)-8:]) > op.through) {
			return errors.New("invalid Raft journal trim")
		}
		length += opHeader + len(op.key) + len(op.value)
		if op.through != 0 {
			length += 8
		}
		if length > limit {
			return errors.New("Raft journal frame exceeds byte budget")
		}
	}
	buf := *frame
	for _, op := range ops {
		kind := walPut
		data := op.value
		if op.through != 0 {
			kind = walTrim
			data = binary.BigEndian.AppendUint64(nil, op.through)
		} else if op.remove {
			kind = walRemove
		}
		buf = append(buf, kind)
		buf = binary.BigEndian.AppendUint16(buf, uint16(len(op.key)))
		buf = binary.BigEndian.AppendUint32(buf, uint32(len(data)))
		buf = append(buf, op.key...)
		buf = append(buf, data...)
	}
	*frame = buf
	return nil
}

func (w *walLog) drop(key string) {
	if prev, ok := w.rows[key]; ok {
		size := opHeader + len(key) + prev.length
		w.segmentLive[prev.segment] -= size
		w.live -= int64(size)
		delete(w.rows, key)
	}
}

// Range changes affect only the addressed group's log entries. Even a very
// large trim consumes one physical operation, including on a shared stripe.
func (w *walLog) trim(first []byte, through uint64) error {
	if len(first) < 9 || first[len(first)-9] != 1 {
		return errors.New("invalid trim namespace")
	}
	prefix := first[:len(first)-8]
	start := binary.BigEndian.Uint64(first[len(first)-8:])
	if start == 0 || start > through {
		return errors.New("invalid trim range")
	}
	if through-start > uint64(len(w.rows)) {
		for key := range w.rows {
			if len(key) == len(first) && strings.HasPrefix(key, string(prefix)) {
				index := binary.BigEndian.Uint64([]byte(key[len(prefix):]))
				if start <= index && index <= through {
					w.drop(key)
				}
			}
		}
		return nil
	}
	key := bytes.Clone(first)
	for i := start; ; i++ {
		binary.BigEndian.PutUint64(key[len(prefix):], i)
		w.drop(string(key))
		if i == through {
			break
		}
	}
	return nil
}

func walkJournalFrame(offset int64, frame []byte, visit func(kind byte, offset int64, key, data []byte) error) error {
	for at := frameHeader; at < len(frame); {
		if len(frame)-at < opHeader {
			return errors.New("short Raft journal operation")
		}
		kind := frame[at]
		kl, vl := int(binary.BigEndian.Uint16(frame[at+1:])), int(binary.BigEndian.Uint32(frame[at+3:]))
		at += opHeader
		if kl == 0 || vl > maxJournalRecord || kl+vl > len(frame)-at {
			return errors.New("invalid Raft journal operation")
		}
		key := frame[at : at+kl]
		at += kl
		data := frame[at : at+vl]
		if err := visit(kind, offset+int64(at), key, data); err != nil {
			return err
		}
		at += vl
	}
	return nil
}

func (w *walLog) indexFrame(segment uint64, offset int64, frame []byte) error {
	return walkJournalFrame(offset, frame, func(kind byte, at int64, key, data []byte) error {
		switch kind {
		case walPut:
			w.drop(string(key))
			w.rows[string(key)] = location{segment, at, len(data), sha256.Sum256(data)}
			size := opHeader + len(key) + len(data)
			w.segmentLive[segment] += size
			w.live += int64(size)
		case walRemove:
			if len(data) != 0 {
				return errors.New("invalid Raft journal removal")
			}
			w.drop(string(key))
		case walTrim:
			if len(data) != 8 {
				return errors.New("invalid Raft journal trim")
			}
			if err := w.trim(key, binary.BigEndian.Uint64(data)); err != nil {
				return err
			}
		default:
			return errors.New("unsupported Raft journal operation")
		}
		return nil
	})
}

// A failure after issuing either write is uncertain. No subsequent writer
// can publish a success on this handle until recovery validates the files.
func (w *walLog) appendFrame(buf []byte) error {
	if len(buf) <= frameHeader || len(buf) > maxFrameBytes {
		return errors.New("invalid WAL frame size")
	}
	if w.end > walHeader && w.end-walHeader+int64(len(buf)) > w.segmentBytes {
		if err := w.rotate(); err != nil {
			return err
		}
	}
	binary.BigEndian.PutUint32(buf, uint32(len(buf)))
	sum := sha256.Sum256(buf[frameHeader:])
	copy(buf[4:frameHeader], sum[:])
	end := w.end + int64(len(buf))
	if _, err := w.active.WriteAt(buf, w.end); err != nil {
		return err
	}
	if _, err := w.active.WriteAt(w.selector(walMagic, w.last, uint64(end)), 0); err != nil {
		return err
	}
	if err := w.active.Sync(); err != nil {
		return err
	}
	if err := w.indexFrame(w.last, w.end, buf); err != nil {
		return err
	}
	w.end = end
	w.total += int64(len(buf))
	return nil
}

// Copy the surviving rows of one sealed segment. The old selector remains
// valid during relocation, since every copied value is identical to the
// latest live one. Publishing a new first segment precedes unlink.
func (w *walLog) retire() error {
	if w.first >= w.last || w.total-w.live < max(w.segmentBytes, w.live) {
		return nil
	}
	path := w.path(w.first)
	live := w.segmentLive[w.first]
	if live < 0 || live > maxFrameBytes-frameHeader {
		return errors.New("invalid live byte count in Raft journal")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	// Bound the scan and allocation by this segment rather than the
	// Store's full index. A stale copy of an overwritten row is ignored
	// even if its key survives at a different offset in this same file.
	frame := make([]byte, frameHeader, frameHeader+live)
	var copyRows func(uint64, int64, []byte) error
	if live != 0 {
		copyRows = func(segment uint64, offset int64, data []byte) error {
			return walkJournalFrame(offset, data, func(kind byte, at int64, key, value []byte) error {
				pos := w.rows[string(key)]
				if kind != walPut || pos.segment != segment || pos.offset != at {
					return nil
				}
				if len(value) != pos.length || sha256.Sum256(value) != pos.sum {
					return errors.New("damaged journal row during relocation")
				}
				return addJournalOps(&frame, []journalOp{{key: key, value: value}}, frameHeader+live)
			})
		}
	}
	end, err := w.readSegment(context.Background(), f, w.first, copyRows)
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if len(frame) != frameHeader+live {
		return errors.New("missing live Raft journal rows during relocation")
	}
	if len(frame) > frameHeader {
		if err := w.appendFrame(frame); err != nil {
			return err
		}
	}
	if err := w.publish(w.first+1, w.last); err != nil {
		return err
	}
	delete(w.segmentLive, w.first)
	w.first++
	w.total -= end - walHeader
	if err := os.Remove(path); err != nil {
		return err
	}
	return w.dir.Sync()
}

func (w *walLog) commit(buf []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.dir == nil {
		return ErrClosed
	}
	if w.failed != nil {
		return w.failed
	}
	w.failed = w.appendFrame(buf)
	if w.failed == nil {
		w.failed = w.retire()
	}
	return w.failed
}
