package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	videov1 "git.xsenth.com/neosenth/vihi-gen-go/video/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/video/v1/videov1connect"
	"github.com/google/uuid"
)

// VideoClient calls InternalVideoService for video existence/readiness checks.
type VideoClient struct {
	client videov1connect.InternalVideoServiceClient
}

func NewVideoClient(baseURL string, timeout time.Duration) *VideoClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := videov1connect.NewInternalVideoServiceClient(httpClient, baseURL, connect.WithGRPC())
	return &VideoClient{client: client}
}

// IsVideoAvailable returns true when video can be resolved through internal playback lookup.
// Deleted/unavailable videos return false.
func (c *VideoClient) IsVideoAvailable(ctx context.Context, videoID uuid.UUID) (bool, error) {
	req := connect.NewRequest(&videov1.BatchGetPlaybackURLsRequest{
		VideoIds: []string{videoID.String()},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetPlaybackURLs(ctx, req)
	if err != nil {
		return false, fmt.Errorf("video service BatchGetPlaybackURLs: %w", err)
	}
	if resp.Msg == nil || len(resp.Msg.Entries) == 0 {
		return false, nil
	}
	entry := resp.Msg.Entries[0]
	return entry != nil && entry.VideoId == videoID.String(), nil
}

// ThumbnailURLForVideo returns the CDN thumbnail URL for a ready, public video, or "" if unavailable.
func (c *VideoClient) ThumbnailURLForVideo(ctx context.Context, videoID uuid.UUID) (string, error) {
	if c == nil || videoID == uuid.Nil {
		return "", nil
	}
	req := connect.NewRequest(&videov1.BatchGetPlaybackURLsRequest{
		VideoIds: []string{videoID.String()},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetPlaybackURLs(ctx, req)
	if err != nil {
		return "", fmt.Errorf("video service BatchGetPlaybackURLs: %w", err)
	}
	for _, e := range resp.Msg.GetEntries() {
		if e != nil && e.VideoId == videoID.String() {
			return strings.TrimSpace(e.ThumbnailUrl), nil
		}
	}
	return "", nil
}
