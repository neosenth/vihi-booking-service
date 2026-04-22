package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	localizationv1 "git.xsenth.com/neosenth/vihi-gen-go/localization/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/localization/v1/localizationv1connect"
)

type LocalizationResourceKey struct {
	ResourceType string
	ResourceID   string
	FieldName    string
}

type LocalizationClient struct {
	client localizationv1connect.LocalizationServiceClient
}

func NewLocalizationClient(baseURL string, timeout time.Duration) *LocalizationClient {
	if timeout <= 0 {
		timeout = 3 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	return &LocalizationClient{
		client: localizationv1connect.NewLocalizationServiceClient(
			httpClient,
			strings.TrimRight(baseURL, "/"),
			connect.WithGRPC(),
		),
	}
}

func (c *LocalizationClient) BatchResolveText(ctx context.Context, locale string, keys []LocalizationResourceKey) (map[LocalizationResourceKey]*commonv1.LocalizedText, error) {
	if c == nil || len(keys) == 0 {
		return map[LocalizationResourceKey]*commonv1.LocalizedText{}, nil
	}
	items := make([]*localizationv1.BatchResolveTextItem, 0, len(keys))
	for _, key := range keys {
		key.ResourceType = strings.TrimSpace(key.ResourceType)
		key.ResourceID = strings.TrimSpace(key.ResourceID)
		key.FieldName = strings.TrimSpace(key.FieldName)
		if key.ResourceType == "" || key.ResourceID == "" || key.FieldName == "" {
			continue
		}
		items = append(items, &localizationv1.BatchResolveTextItem{
			Key: &localizationv1.TextResourceKey{
				ResourceType: key.ResourceType,
				ResourceId:   key.ResourceID,
				FieldName:    key.FieldName,
			},
		})
	}
	req := connect.NewRequest(&localizationv1.BatchResolveTextRequest{
		Items:         items,
		LocaleContext: &commonv1.LocaleContext{Locale: locale},
	})
	req.Header().Set(serviceNameHeader, serviceName)
	resp, err := c.client.BatchResolveText(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("localization BatchResolveText: %w", err)
	}
	out := make(map[LocalizationResourceKey]*commonv1.LocalizedText, len(resp.Msg.GetItems()))
	for _, item := range resp.Msg.GetItems() {
		key := item.GetKey()
		if key == nil {
			continue
		}
		out[LocalizationResourceKey{
			ResourceType: key.GetResourceType(),
			ResourceID:   key.GetResourceId(),
			FieldName:    key.GetFieldName(),
		}] = item.GetText()
	}
	return out, nil
}
