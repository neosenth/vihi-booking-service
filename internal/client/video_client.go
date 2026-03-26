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

// BatchThumbnailURLsForVideos returns thumbnail URLs keyed by video ID using one internal playback lookup.
func (c *VideoClient) BatchThumbnailURLsForVideos(ctx context.Context, videoIDs []uuid.UUID) (map[uuid.UUID]string, error) {
	if c == nil || len(videoIDs) == 0 {
		return map[uuid.UUID]string{}, nil
	}

	ids := make([]string, 0, len(videoIDs))
	seen := make(map[uuid.UUID]struct{}, len(videoIDs))
	for _, videoID := range videoIDs {
		if videoID == uuid.Nil {
			continue
		}
		if _, ok := seen[videoID]; ok {
			continue
		}
		seen[videoID] = struct{}{}
		ids = append(ids, videoID.String())
	}
	if len(ids) == 0 {
		return map[uuid.UUID]string{}, nil
	}

	req := connect.NewRequest(&videov1.BatchGetPlaybackURLsRequest{
		VideoIds: ids,
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetPlaybackURLs(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("video service BatchGetPlaybackURLs: %w", err)
	}

	out := make(map[uuid.UUID]string, len(resp.Msg.GetEntries()))
	for _, entry := range resp.Msg.GetEntries() {
		if entry == nil {
			continue
		}
		videoID, parseErr := uuid.Parse(strings.TrimSpace(entry.GetVideoId()))
		if parseErr != nil || videoID == uuid.Nil {
			continue
		}
		out[videoID] = strings.TrimSpace(entry.GetThumbnailUrl())
	}
	return out, nil
}
