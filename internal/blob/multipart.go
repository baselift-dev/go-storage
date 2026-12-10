package blob

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"
	"golang.org/x/sys/unix"
)

const fileMultipartDirectory = ".go-storage-multipart"

type fileMultipartMetadata struct {
	Key          string            `json:"key"`
	ContentType  string            `json:"contentType"`
	CacheControl string            `json:"cacheControl"`
	Metadata     map[string]string `json:"metadata"`
}

func (s *FileStore) BeginMultipart(_ context.Context, key, contentType, cacheControl string, metadata map[string]string) (string, error) {
	if _, err := s.path(key); err != nil {
		return "", err
	}
	id := uuid.NewString()
	directory, err := s.multipartDirectory(id)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return "", err
	}
	raw, err := json.Marshal(fileMultipartMetadata{Key: key, ContentType: contentType, CacheControl: cacheControl, Metadata: metadata})
	if err != nil {
		_ = os.RemoveAll(directory)
		return "", err
	}
	if err := os.WriteFile(filepath.Join(directory, "metadata.json"), raw, 0o640); err != nil {
		_ = os.RemoveAll(directory)
		return "", err
	}
	return id, nil
}

func (s *FileStore) WriteMultipartPart(ctx context.Context, key, uploadID string, number int, body io.Reader, size int64) (minio.ObjectPart, error) {
	if number < 1 || number > 10000 || size < 0 {
		return minio.ObjectPart{}, fmt.Errorf("invalid multipart part")
	}
	unlock, err := s.lockMultipartPart(ctx, uploadID, number)
	if err != nil {
		return minio.ObjectPart{}, err
	}
	defer unlock()
	directory, metadata, err := s.loadMultipart(uploadID, key)
	if err != nil {
		return minio.ObjectPart{}, err
	}
	_ = metadata
	temp, err := os.CreateTemp(directory, ".part-*")
	if err != nil {
		return minio.ObjectPart{}, err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	hash := md5.New()
	written, copyErr := io.Copy(io.MultiWriter(temp, hash), &contextReader{ctx: ctx, reader: body})
	if closeErr := temp.Close(); copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		return minio.ObjectPart{}, copyErr
	}
	if written != size {
		return minio.ObjectPart{}, fmt.Errorf("content length does not match body")
	}
	if err := ctx.Err(); err != nil {
		return minio.ObjectPart{}, err
	}
	partPath := filepath.Join(directory, fmt.Sprintf("part-%05d", number))
	if err := os.Rename(tempName, partPath); err != nil {
		return minio.ObjectPart{}, err
	}
	etag := hex.EncodeToString(hash.Sum(nil))
	if err := os.WriteFile(partPath+".etag", []byte(etag), 0o640); err != nil {
		_ = os.Remove(partPath)
		return minio.ObjectPart{}, err
	}
	return minio.ObjectPart{PartNumber: number, ETag: etag, Size: written}, nil
}

func (s *FileStore) FinishMultipart(ctx context.Context, key, uploadID string, parts []minio.CompletePart) (minio.UploadInfo, error) {
	unlock, err := s.lockMultipartTerminal(ctx, uploadID)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	defer unlock()
	directory, metadata, err := s.loadMultipart(uploadID, key)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	if len(parts) == 0 {
		return minio.UploadInfo{}, fmt.Errorf("multipart upload has no parts")
	}
	sorted := append([]minio.CompletePart(nil), parts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].PartNumber < sorted[j].PartNumber })
	paths := make([]string, 0, len(sorted))
	var total int64
	last := 0
	for _, part := range sorted {
		if part.PartNumber < 1 || part.PartNumber == last {
			return minio.UploadInfo{}, fmt.Errorf("invalid multipart part order")
		}
		last = part.PartNumber
		partPath := filepath.Join(directory, fmt.Sprintf("part-%05d", part.PartNumber))
		storedETag, readErr := os.ReadFile(partPath + ".etag")
		if readErr != nil {
			return minio.UploadInfo{}, fmt.Errorf("read multipart part %d: %w", part.PartNumber, readErr)
		}
		if strings.Trim(string(storedETag), "\"") != strings.Trim(part.ETag, "\"") {
			return minio.UploadInfo{}, fmt.Errorf("multipart part %d etag mismatch", part.PartNumber)
		}
		info, statErr := os.Stat(partPath)
		if statErr != nil {
			return minio.UploadInfo{}, statErr
		}
		total += info.Size()
		paths = append(paths, partPath)
	}
	reader := &sequentialFileReader{paths: paths}
	defer reader.Close()
	etag, err := s.Put(ctx, key, reader, total, metadata.ContentType, metadata.Metadata)
	if err != nil {
		return minio.UploadInfo{}, err
	}
	if err := os.RemoveAll(directory); err != nil {
		return minio.UploadInfo{}, err
	}
	return minio.UploadInfo{Key: key, ETag: etag, Size: total}, nil
}

func (s *FileStore) CancelMultipart(ctx context.Context, key, uploadID string) error {
	unlock, err := s.lockMultipartTerminal(ctx, uploadID)
	if err != nil {
		return err
	}
	defer unlock()
	directory, _, err := s.loadMultipart(uploadID, key)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return os.RemoveAll(directory)
}

// File-provider locks complement the database lease. A database lease can
// expire while an old process is still inside a filesystem call; without a
// provider-side fence, that stale process could overwrite a newer part after
// takeover. Writers hold a shared upload lock plus an exclusive part lock, so
// distinct parts stay parallel while complete/abort excludes every part. The
// Lock files are selected from bounded terminal/part stripe sets. They
// intentionally persist because unlinking advisory-lock files can create two
// independently locked inodes during a cross-process race; striping caps that
// persistent footprint while preserving same-operation exclusion.
func (s *FileStore) lockMultipartPart(ctx context.Context, uploadID string, number int) (func(), error) {
	terminalUnlock, err := s.lockMultipartFile(ctx, uploadID, "terminal", unix.LOCK_SH)
	if err != nil {
		return nil, err
	}
	partUnlock, err := s.lockMultipartFile(ctx, uploadID, fmt.Sprintf("part-%05d", number), unix.LOCK_EX)
	if err != nil {
		terminalUnlock()
		return nil, err
	}
	return func() {
		partUnlock()
		terminalUnlock()
	}, nil
}

func (s *FileStore) lockMultipartTerminal(ctx context.Context, uploadID string) (func(), error) {
	return s.lockMultipartFile(ctx, uploadID, "terminal", unix.LOCK_EX)
}

func (s *FileStore) lockMultipartFile(ctx context.Context, uploadID, suffix string, mode int) (func(), error) {
	if _, err := s.multipartDirectory(uploadID); err != nil {
		return nil, err
	}
	lockRoot := filepath.Join(s.root, fileMultipartDirectory, ".locks")
	if err := os.MkdirAll(lockRoot, 0o750); err != nil {
		return nil, err
	}
	class := "part"
	if suffix == "terminal" {
		class = "terminal"
	}
	digest := sha256.Sum256([]byte(uploadID + "\x00" + suffix))
	stripe := binary.BigEndian.Uint32(digest[:4]) % 4096
	lockPath := filepath.Join(lockRoot, fmt.Sprintf("%s-%04d.lock", class, stripe))
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o640)
	if err != nil {
		return nil, err
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			_ = file.Close()
			return nil, err
		}
		err = unix.Flock(int(file.Fd()), mode|unix.LOCK_NB)
		if err == nil {
			return func() {
				_ = unix.Flock(int(file.Fd()), unix.LOCK_UN)
				_ = file.Close()
			}, nil
		}
		if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
			_ = file.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			_ = file.Close()
			return nil, ctx.Err()
		case <-ticker.C:
		}
	}
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r *contextReader) Read(buffer []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(buffer)
}

func (s *FileStore) multipartDirectory(uploadID string) (string, error) {
	if uploadID == "" || uploadID == "." || uploadID == ".." || strings.ContainsAny(uploadID, `/\\`) {
		return "", fmt.Errorf("invalid multipart upload id")
	}
	root := filepath.Join(s.root, fileMultipartDirectory)
	directory := filepath.Join(root, uploadID)
	if filepath.Dir(directory) != root {
		return "", fmt.Errorf("invalid multipart upload id")
	}
	return directory, nil
}

func (s *FileStore) loadMultipart(uploadID, key string) (string, fileMultipartMetadata, error) {
	directory, err := s.multipartDirectory(uploadID)
	if err != nil {
		return "", fileMultipartMetadata{}, err
	}
	raw, err := os.ReadFile(filepath.Join(directory, "metadata.json"))
	if err != nil {
		return "", fileMultipartMetadata{}, err
	}
	metadata := fileMultipartMetadata{}
	if err := json.Unmarshal(raw, &metadata); err != nil {
		return "", fileMultipartMetadata{}, err
	}
	if metadata.Key != key {
		return "", fileMultipartMetadata{}, fmt.Errorf("multipart upload key mismatch")
	}
	return directory, metadata, nil
}

// sequentialFileReader bounds descriptor use even for the S3 maximum of ten
// thousand parts. It opens the next part only after closing the previous one.
type sequentialFileReader struct {
	paths   []string
	index   int
	current *os.File
}

func (r *sequentialFileReader) Read(p []byte) (int, error) {
	for {
		if r.current == nil {
			if r.index >= len(r.paths) {
				return 0, io.EOF
			}
			file, err := os.Open(r.paths[r.index])
			if err != nil {
				return 0, err
			}
			r.current = file
			r.index++
		}
		n, err := r.current.Read(p)
		if err == io.EOF {
			_ = r.current.Close()
			r.current = nil
			if n > 0 {
				return n, nil
			}
			continue
		}
		return n, err
	}
}

func (r *sequentialFileReader) Close() error {
	if r.current == nil {
		return nil
	}
	err := r.current.Close()
	r.current = nil
	return err
}
