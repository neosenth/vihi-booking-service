package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	contentv1 "git.xsenth.com/neosenth/vihi-gen-go/content/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/content/v1/contentv1connect"
)

// ContentClient calls InternalContentService for content/job projection updates.
type ContentClient struct {
	client contentv1connect.InternalContentServiceClient
}

func NewContentClient(baseURL string, timeout time.Duration) *ContentClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &ContentClient{
		client: contentv1connect.NewInternalContentServiceClient(
			httpClient,
			strings.TrimRight(baseURL, "/"),
			connect.WithGRPC(),
		),
	}
}

func (c *ContentClient) AttachJobExtension(ctx context.Context, reqMsg *contentv1.AttachJobExtensionRequest) error {
	if c == nil {
		return nil
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(serviceNameHeader, serviceName)
	if _, err := c.client.AttachJobExtension(ctx, req); err != nil {
		return fmt.Errorf("content service AttachJobExtension: %w", err)
	}
	return nil
}

func (c *ContentClient) BatchGetContentsByIDs(ctx context.Context, contentIDs []string) (map[string]*contentv1.Content, error) {
	if c == nil || len(contentIDs) == 0 {
		return map[string]*contentv1.Content{}, nil
	}
	req := connect.NewRequest(&contentv1.BatchGetContentsByIdsRequest{ContentIds: contentIDs})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchGetContentsByIds(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("content service BatchGetContentsByIds: %w", err)
	}
	out := make(map[string]*contentv1.Content, len(resp.Msg.GetItems()))
	for _, item := range resp.Msg.GetItems() {
		if item == nil || strings.TrimSpace(item.GetContentId()) == "" {
			continue
		}
		out[item.GetContentId()] = item
	}
	return out, nil
}
