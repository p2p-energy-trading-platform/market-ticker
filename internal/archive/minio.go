package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

var ErrArchiveConflict = errors.New("immutable archive object conflict")

type MinIOStore struct {
	client *minio.Client
	bucket string
}

func NewMinIOStore(
	endpoint, accessKey, secretKey, bucket string,
	secure bool,
) (*MinIOStore, error) {
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(accessKey, secretKey, ""),
		Secure: secure,
	})
	if err != nil {
		return nil, err
	}

	return &MinIOStore{client: client, bucket: bucket}, nil
}

// PutImmutable creates an object without overwriting an existing version.
func (s *MinIOStore) PutImmutable(
	ctx context.Context,
	name string,
	data []byte,
	contentType string,
) error {
	opts := minio.PutObjectOptions{
		ContentType:      contentType,
		DisableMultipart: true,
	}

	opts.SetMatchETagExcept("*")

	_, err := s.client.PutObject(
		ctx,
		s.bucket,
		name,
		bytes.NewReader(data),
		int64(len(data)),
		opts,
	)

	if err == nil {
		return nil
	}

	response := minio.ToErrorResponse(err)

	if response.StatusCode != 412 &&
		response.StatusCode != 409 &&
		response.Code != "PreconditionFailed" &&
		response.Code != "ConditionalRequestConflict" {
		return err
	}

	// A duplicate is successful only if its content is identical.
	existing, err := s.Read(ctx, name, int64(len(data)))
	if err != nil {
		return err
	}

	if !bytes.Equal(existing, data) {
		return fmt.Errorf("%w: %s", ErrArchiveConflict, name)
	}

	return nil
}

func (s *MinIOStore) Read(
	ctx context.Context,
	name string,
	maxBytes int64,
) ([]byte, error) {
	object, err := s.client.GetObject(
		ctx,
		s.bucket,
		name,
		minio.GetObjectOptions{},
	)
	if err != nil {
		return nil, err
	}
	data, readErr := io.ReadAll(io.LimitReader(object, maxBytes+1))
	closeErr := object.Close()

	if readErr != nil {
		return nil, readErr
	}

	if closeErr != nil {
		return nil, fmt.Errorf("close archive object: %w", closeErr)
	}

	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("archive object exceeds size limit: %s", name)
	}

	return data, nil
}

func (s *MinIOStore) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string

	for object := range s.client.ListObjects(
		ctx,
		s.bucket,
		minio.ListObjectsOptions{
			Prefix:    prefix,
			Recursive: true,
		},
	) {
		if object.Err != nil {
			return nil, object.Err
		}

		names = append(names, object.Key)
	}

	return names, nil
}
