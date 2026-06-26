package s3

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

type ClientConfig struct {
	Endpoint        string
	Region          string
	AccessKeyID     string
	SecretAccessKey string
	MediaBucket     string
	UsePathStyle    bool
	UseSSL          bool
	UploadExpiry    time.Duration
}

type Client struct {
	s3Client      *awss3.Client
	presignClient *awss3.PresignClient
	mediaBucket   string
	uploadExpiry  time.Duration
}

type PresignedUploadResult struct {
	UploadURL string
	Headers   map[string]string
	ExpiresAt time.Time
	S3Key     string
	S3Bucket  string
	UploadID  string
}

func NewClient(cfg ClientConfig) (*Client, error) {
	region := cfg.Region
	if region == "" {
		region = "us-east-1"
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(
		context.Background(),
		awsconfig.WithRegion(region),
		awsconfig.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID, cfg.SecretAccessKey, "",
		)),
	)
	if err != nil {
		return nil, fmt.Errorf("load aws config: %w", err)
	}

	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint != "" && !strings.HasPrefix(endpoint, "http") {
		scheme := "http"
		if cfg.UseSSL {
			scheme = "https"
		}
		endpoint = fmt.Sprintf("%s://%s", scheme, endpoint)
	}
	s3Client := awss3.NewFromConfig(awsCfg, func(o *awss3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		o.UsePathStyle = cfg.UsePathStyle
	})
	expiry := cfg.UploadExpiry
	if expiry <= 0 {
		expiry = 24 * time.Hour
	}
	return &Client{
		s3Client:      s3Client,
		presignClient: awss3.NewPresignClient(s3Client),
		mediaBucket:   cfg.MediaBucket,
		uploadExpiry:  expiry,
	}, nil
}

func (c *Client) GenerateReviewMediaUploadURL(
	ctx context.Context,
	contentType string,
	filename string,
	mediaKind string,
	assetRole string,
) (*PresignedUploadResult, error) {
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	if kind != "image" && kind != "video" {
		return nil, fmt.Errorf("invalid media kind")
	}
	role := strings.ToLower(strings.TrimSpace(assetRole))
	if role != "source" && role != "thumbnail" {
		return nil, fmt.Errorf("invalid asset role")
	}
	uploadID := uuid.New().String()
	ext := deriveExtension(filename, contentType)
	now := time.Now().UTC()
	prefix := fmt.Sprintf("review/%ss", kind)
	if role == "thumbnail" {
		prefix = "review/thumbnails"
	}
	s3Key := fmt.Sprintf("%s/%d/%02d/%s%s", prefix, now.Year(), now.Month(), uploadID, ext)

	presignReq, err := c.presignClient.PresignPutObject(
		ctx,
		&awss3.PutObjectInput{
			Bucket:      aws.String(c.mediaBucket),
			Key:         aws.String(s3Key),
			ContentType: aws.String(contentType),
		},
		awss3.WithPresignExpires(c.uploadExpiry),
	)
	if err != nil {
		return nil, fmt.Errorf("generate presigned url: %w", err)
	}

	headers := map[string]string{"Content-Type": contentType}
	for key, vals := range presignReq.SignedHeader {
		if len(vals) > 0 {
			headers[key] = vals[0]
		}
	}

	return &PresignedUploadResult{
		UploadURL: presignReq.URL,
		Headers:   headers,
		ExpiresAt: time.Now().Add(c.uploadExpiry),
		S3Key:     s3Key,
		S3Bucket:  c.mediaBucket,
		UploadID:  uploadID,
	}, nil
}

// GenerateCatalogMediaUploadURL mints a presigned PUT URL for a curated catalog
// or banner image. `purpose` selects the key prefix ("category" | "banner"); the
// returned UploadID is the object key the caller echoes back to confirm.
func (c *Client) GenerateCatalogMediaUploadURL(
	ctx context.Context,
	purpose string,
	filename string,
	contentType string,
) (*PresignedUploadResult, error) {
	var prefix string
	switch strings.ToLower(strings.TrimSpace(purpose)) {
	case "category":
		prefix = "catalog/categories"
	case "banner":
		prefix = "catalog/banners"
	case "city":
		prefix = "catalog/cities"
	default:
		return nil, fmt.Errorf("invalid purpose %q (want category|banner|city)", purpose)
	}

	uploadID := uuid.New().String()
	ext := deriveExtension(filename, contentType)
	now := time.Now().UTC()
	s3Key := fmt.Sprintf("%s/%d_%s%s", prefix, now.Unix(), uploadID, ext)

	presignReq, err := c.presignClient.PresignPutObject(
		ctx,
		&awss3.PutObjectInput{
			Bucket:      aws.String(c.mediaBucket),
			Key:         aws.String(s3Key),
			ContentType: aws.String(contentType),
		},
		awss3.WithPresignExpires(c.uploadExpiry),
	)
	if err != nil {
		return nil, fmt.Errorf("generate presigned url: %w", err)
	}

	headers := map[string]string{"Content-Type": contentType}
	for key, vals := range presignReq.SignedHeader {
		if len(vals) > 0 {
			headers[key] = vals[0]
		}
	}

	return &PresignedUploadResult{
		UploadURL: presignReq.URL,
		Headers:   headers,
		ExpiresAt: time.Now().Add(c.uploadExpiry),
		S3Key:     s3Key,
		S3Bucket:  c.mediaBucket,
		UploadID:  uploadID,
	}, nil
}

func (c *Client) HeadObject(ctx context.Context, bucket, key string) (*awss3.HeadObjectOutput, error) {
	return c.s3Client.HeadObject(ctx, &awss3.HeadObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
	})
}

func (c *Client) GetMediaBucket() string {
	return c.mediaBucket
}

func deriveExtension(filename, contentType string) string {
	if ext := filepath.Ext(filename); ext != "" {
		return ext
	}
	ct := strings.ToLower(strings.TrimSpace(contentType))
	switch {
	case strings.HasPrefix(ct, "image/jpeg"):
		return ".jpg"
	case strings.HasPrefix(ct, "image/png"):
		return ".png"
	case strings.HasPrefix(ct, "image/webp"):
		return ".webp"
	case strings.HasPrefix(ct, "image/gif"):
		return ".gif"
	case strings.HasPrefix(ct, "video/mp4"):
		return ".mp4"
	case strings.HasPrefix(ct, "video/quicktime"):
		return ".mov"
	case strings.HasPrefix(ct, "video/webm"):
		return ".webm"
	default:
		return ""
	}
}
