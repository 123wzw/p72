package minio

import (
	"bytes"
	"context"
	"io"
	"pulsar-master/internal/config"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"go.uber.org/zap"
)

type Client struct {
	client *minio.Client
	bucket string
	logger *zap.Logger
}

func NewClient(cfg *config.Config, logger *zap.Logger) (*Client, error) {
	minioClient, err := minio.New(cfg.MinIOEndpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.MinIOAccessKey, cfg.MinIOSecretKey, ""),
		Secure: cfg.MinIOUseSSL,
	})
	if err != nil {
		return nil, err
	}

	client := &Client{
		client: minioClient,
		bucket: cfg.MinIOBucket,
		logger: logger,
	}

	if err := client.ensureBucket(); err != nil {
		return nil, err
	}

	return client, nil
}

func (c *Client) ensureBucket() error {
	ctx := context.Background()
	exists, err := c.client.BucketExists(ctx, c.bucket)
	if err != nil {
		return err
	}

	if !exists {
		err = c.client.MakeBucket(ctx, c.bucket, minio.MakeBucketOptions{})
		if err != nil {
			return err
		}
		c.logger.Info("Created bucket", zap.String("bucket", c.bucket))
	}

	return nil
}

func (c *Client) UploadFITS(ctx context.Context, objectKey string, data []byte) error {
	_, err := c.client.PutObject(ctx, c.bucket, objectKey,
		bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: "application/fits"})
	if err != nil {
		c.logger.Error("Failed to upload FITS file",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return err
	}

	c.logger.Info("FITS file uploaded", zap.String("key", objectKey))
	return nil
}

func (c *Client) DownloadFITS(ctx context.Context, objectKey string) ([]byte, error) {
	obj, err := c.client.GetObject(ctx, c.bucket, objectKey, minio.GetObjectOptions{})
	if err != nil {
		c.logger.Error("Failed to get FITS file",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return nil, err
	}
	defer obj.Close()

	data, err := io.ReadAll(obj)
	if err != nil {
		c.logger.Error("Failed to read FITS file",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return nil, err
	}

	return data, nil
}

func (c *Client) UploadResult(ctx context.Context, objectKey string, data []byte) error {
	_, err := c.client.PutObject(ctx, c.bucket, objectKey,
		bytes.NewReader(data), int64(len(data)),
		minio.PutObjectOptions{ContentType: "application/json"})
	if err != nil {
		c.logger.Error("Failed to upload result",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return err
	}

	c.logger.Info("Result uploaded", zap.String("key", objectKey))
	return nil
}

func (c *Client) DownloadResult(ctx context.Context, objectKey string) ([]byte, error) {
	obj, err := c.client.GetObject(ctx, c.bucket, objectKey, minio.GetObjectOptions{})
	if err != nil {
		c.logger.Error("Failed to get result",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return nil, err
	}
	defer obj.Close()

	data, err := io.ReadAll(obj)
	if err != nil {
		c.logger.Error("Failed to read result",
			zap.String("key", objectKey),
			zap.Error(err),
		)
		return nil, err
	}

	return data, nil
}

func (c *Client) GetPresignedURL(ctx context.Context, objectKey string) (string, error) {
	url, err := c.client.PresignedGetObject(ctx, c.bucket, objectKey, 3600*24*7, nil)
	if err != nil {
		return "", err
	}
	return url.String(), nil
}
