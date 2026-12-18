package warmup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const downloadAttempts = 3

// GroupIDPrefix is reserved for manifest-based bootstrap and its joining peers.
const GroupIDPrefix = "warmup/"

// GroupID binds a cold Raft group to the dump generation, region and partition.
func GroupID(generation, region string, partitionID uint32) string {
	return fmt.Sprintf("%s%s/%s/%d", GroupIDPrefix, generation, region, partitionID)
}

// ReadManifest reads a local bundle manifest staged alongside its checkpoints.
func ReadManifest(path string) (Manifest, error) {
	file, err := os.Open(path)
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	return DecodeManifest(file)
}

// FetchPartition stages the manifest and one verified checkpoint in dir. A
// restart reuses the checkpoint if it still matches the pinned manifest.
func FetchPartition(ctx context.Context, source, generation string, partitionID uint32, dir string) (Manifest, PartitionSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return Manifest{}, PartitionSnapshot{}, err
	}
	if generation == "" {
		return Manifest{}, PartitionSnapshot{}, fmt.Errorf("snapshot generation is required")
	}
	manifestURL, err := url.Parse(source)
	if err != nil || manifestURL.Hostname() == "" || manifestURL.User != nil || manifestURL.RawQuery != "" || manifestURL.Fragment != "" {
		return Manifest{}, PartitionSnapshot{}, fmt.Errorf("want an absolute manifest URL without credentials, query or fragment")
	}
	if ip := net.ParseIP(manifestURL.Hostname()); manifestURL.Scheme != "https" && !(manifestURL.Scheme == "http" && ip.IsLoopback()) {
		return Manifest{}, PartitionSnapshot{}, fmt.Errorf("use HTTPS for a remote manifest or HTTP on a loopback address")
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	manifest, err := loadStagedManifest(ctx, client, manifestURL, dir, generation, partitionID)
	if err != nil {
		return Manifest{}, PartitionSnapshot{}, err
	}
	entry := manifest.Partitions[partitionID]
	dst := filepath.Join(dir, entry.File)
	if file, err := os.Open(dst); err == nil {
		verifyErr := copyVerifiedSnapshot(io.Discard, file, entry)
		closeErr := file.Close()
		if verifyErr == nil && closeErr == nil {
			return manifest, entry, ctx.Err()
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Manifest{}, PartitionSnapshot{}, fmt.Errorf("open staged checkpoint: %w", err)
	}
	objectURL := manifestURL.ResolveReference(&url.URL{Path: entry.File})
	if err := retryDownload(ctx, func() error {
		body, err := getObject(ctx, client, objectURL)
		if err != nil {
			return err
		}
		defer body.Close()
		return publishCheckpoint(dir, dst, body, entry)
	}); err != nil {
		return Manifest{}, PartitionSnapshot{}, fmt.Errorf("fetch checkpoint for partition %d: %w", partitionID, err)
	}
	return manifest, entry, nil
}

func loadStagedManifest(ctx context.Context, client *http.Client, manifestURL *url.URL, dir, generation string, partitionID uint32) (Manifest, error) {
	manifest, err := ReadManifest(filepath.Join(dir, ManifestFilename))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return Manifest{}, fmt.Errorf("read staged manifest: %w", err)
	}
	var data []byte
	if errors.Is(err, os.ErrNotExist) {
		if err := retryDownload(ctx, func() error {
			body, err := getObject(ctx, client, manifestURL)
			if err != nil {
				return err
			}
			defer body.Close()
			data, err = io.ReadAll(io.LimitReader(body, MaxManifestBytes+1))
			if err != nil {
				return fmt.Errorf("read snapshot manifest: %w", err)
			}
			if len(data) > MaxManifestBytes {
				return fmt.Errorf("snapshot manifest exceeds the size limit")
			}
			manifest, err = DecodeManifest(bytes.NewReader(data))
			return err
		}); err != nil {
			return Manifest{}, fmt.Errorf("fetch manifest: %w", err)
		}
	}
	if manifest.Generation != generation || partitionID >= manifest.PartitionCount {
		return Manifest{}, fmt.Errorf("manifest does not match the requested generation and partition")
	}
	if data != nil {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return Manifest{}, fmt.Errorf("create staging directory: %w", err)
		}
		if err := stageManifest(dir, manifest, data); err != nil {
			return Manifest{}, fmt.Errorf("stage manifest: %w", err)
		}
	}
	return manifest, nil
}

func stageManifest(dir string, manifest Manifest, data []byte) error {
	file, err := os.CreateTemp(dir, ".manifest-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(data)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	path := filepath.Join(dir, ManifestFilename)
	if err := os.Link(file.Name(), path); !errors.Is(err, os.ErrExist) {
		return err
	}
	previous, err := ReadManifest(path)
	if err != nil {
		return err
	}
	if previous.Generation != manifest.Generation {
		return fmt.Errorf("staging directory is pinned to a different manifest")
	}
	return nil
}

func getObject(ctx context.Context, client *http.Client, objectURL *url.URL) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, objectURL.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build download request: %w", err)
	}
	response, err := client.Do(req)
	if err != nil {
		if requestErr, ok := errors.AsType[*url.Error](err); ok {
			err = requestErr.Err
		}
		return nil, fmt.Errorf("download object: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		response.Body.Close()
		return nil, fmt.Errorf("object store returned HTTP %d", response.StatusCode)
	}
	return response.Body, nil
}

func publishCheckpoint(dir, dst string, in io.Reader, entry PartitionSnapshot) error {
	file, err := os.CreateTemp(dir, ".checkpoint-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	writeErr := copyVerifiedSnapshot(file, in, entry)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	return os.Rename(file.Name(), dst)
}

func copyVerifiedSnapshot(dst io.Writer, in io.Reader, entry PartitionSnapshot) error {
	hash := sha256.New()
	size, err := io.Copy(io.MultiWriter(dst, hash), io.LimitReader(in, entry.Size+1))
	if err != nil {
		return fmt.Errorf("copy checkpoint: %w", err)
	}
	if size != entry.Size || !strings.EqualFold(fmt.Sprintf("%x", hash.Sum(nil)), entry.SHA256) {
		return fmt.Errorf("checkpoint size or SHA-256 mismatch")
	}
	return nil
}

func retryDownload(ctx context.Context, download func() error) error {
	var err error
	for attempt := 0; attempt < downloadAttempts; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
			}
		}
		err = download()
		if err == nil {
			return nil
		}
	}
	return err
}
