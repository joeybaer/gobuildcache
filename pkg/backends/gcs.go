package backends

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"cloud.google.com/go/storage"
)

// GCS implements Backend using Google Cloud Storage.
// This backend only handles GCS operations; local disk caching is handled by server.go.
type GCS struct {
	client     *storage.Client
	bucket     *storage.BucketHandle
	bucketName string
	prefix     string
	ctx        context.Context
}

// NewGCS creates a new GCS-based cache backend.
// bucket is the GCS bucket name where cache files will be stored.
// prefix is an optional prefix for all GCS object names (e.g., "cache/" or "").
func NewGCS(bucket, prefix string) (*GCS, error) {
	ctx := context.Background()

	// Create GCS client using Application Default Credentials
	client, err := storage.NewClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create GCS client: %w", err)
	}

	bucketHandle := client.Bucket(bucket)

	backend := &GCS{
		client:     client,
		bucket:     bucketHandle,
		bucketName: bucket,
		prefix:     prefix,
		ctx:        ctx,
	}

	// Test bucket access
	_, err = bucketHandle.Attrs(ctx)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to access GCS bucket %s: %w", bucket, err)
	}

	return backend, nil
}

// Put stores an object in GCS.
func (g *GCS) Put(actionID, outputID []byte, body io.Reader, bodySize int64) error {
	objectName := g.actionIDToObjectName(actionID)

	// Read the body into a buffer
	var bodyData []byte
	if bodySize > 0 && body != nil {
		bodyData = make([]byte, bodySize)
		n, err := io.ReadFull(body, bodyData)
		if err != nil && err != io.EOF {
			return fmt.Errorf("failed to read body: %w", err)
		}
		if int64(n) != bodySize {
			return fmt.Errorf("size mismatch: expected %d, read %d", bodySize, n)
		}
	}

	// Prepare metadata
	now := time.Now()
	metadata := map[string]string{
		"outputid": hex.EncodeToString(outputID),
		"size":     strconv.FormatInt(bodySize, 10),
		"time":     strconv.FormatInt(now.Unix(), 10),
	}

	// Create object writer
	obj := g.bucket.Object(objectName)
	writer := obj.NewWriter(g.ctx)
	writer.Metadata = metadata

	// Write body data
	if _, err := writer.Write(bodyData); err != nil {
		writer.Close()
		return fmt.Errorf("failed to write to GCS: %w", err)
	}

	// Close the writer to complete the upload
	if err := writer.Close(); err != nil {
		return fmt.Errorf("failed to complete GCS upload: %w", err)
	}

	return nil
}

// Get retrieves an object from GCS.
// Returns the object data as an io.ReadCloser that must be closed by the caller.
func (g *GCS) Get(actionID []byte) ([]byte, io.ReadCloser, int64, *time.Time, bool, error) {
	objectName := g.actionIDToObjectName(actionID)
	obj := g.bucket.Object(objectName)

	// Get object attributes for metadata
	attrs, err := obj.Attrs(g.ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, nil, 0, nil, true, nil
		}
		return nil, nil, 0, nil, true, fmt.Errorf("failed to get GCS object attrs: %w", err)
	}

	// Parse metadata from attributes
	// Note: GCS SDK automatically lowercases metadata keys
	outputIDHex := attrs.Metadata["outputid"]
	sizeStr := attrs.Metadata["size"]
	timeStr := attrs.Metadata["time"]

	outputID, err := hex.DecodeString(outputIDHex)
	if err != nil {
		return nil, nil, 0, nil, true, nil
	}

	size, err := strconv.ParseInt(sizeStr, 10, 64)
	if err != nil {
		return nil, nil, 0, nil, true, nil
	}

	putTimeUnix, err := strconv.ParseInt(timeStr, 10, 64)
	if err != nil {
		return nil, nil, 0, nil, true, nil
	}
	putTime := time.Unix(putTimeUnix, 0)

	// Get the object body
	reader, err := obj.NewReader(g.ctx)
	if err != nil {
		if errors.Is(err, storage.ErrObjectNotExist) {
			return nil, nil, 0, nil, true, nil
		}
		return nil, nil, 0, nil, true, fmt.Errorf("failed to read GCS object: %w", err)
	}

	// Return the GCS object body as a ReadCloser
	// The caller is responsible for closing it
	return outputID, reader, size, &putTime, false, nil
}

// Close performs cleanup operations.
// Unlike S3, GCS client holds resources that must be closed.
func (g *GCS) Close() error {
	if g.client != nil {
		return g.client.Close()
	}
	return nil
}

// Clear removes all entries from the cache in GCS.
func (g *GCS) Clear() error {
	// List all objects with the prefix and delete them
	it := g.bucket.Objects(g.ctx, &storage.Query{
		Prefix: g.prefix,
	})

	for {
		attrs, err := it.Next()
		if errors.Is(err, storage.ErrBucketNotExist) {
			return fmt.Errorf("bucket does not exist: %w", err)
		}
		if err != nil {
			// Check for iterator exhaustion
			if err.Error() == "no more items in iterator" {
				break
			}
			// Check for actual end of iteration (iterator.Done)
			if err == storage.ErrObjectNotExist {
				break
			}
			// Handle the standard iterator done case
			break
		}

		// Delete the object
		if err := g.bucket.Object(attrs.Name).Delete(g.ctx); err != nil {
			// Ignore not found errors (object may have been deleted by another process)
			if !errors.Is(err, storage.ErrObjectNotExist) {
				return fmt.Errorf("failed to delete GCS object %s: %w", attrs.Name, err)
			}
		}
	}

	return nil
}

// actionIDToObjectName converts an actionID to a GCS object name.
func (g *GCS) actionIDToObjectName(actionID []byte) string {
	hexID := hex.EncodeToString(actionID)
	if g.prefix != "" {
		return g.prefix + hexID
	}
	return hexID
}
