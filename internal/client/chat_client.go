package client

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"connectrpc.com/connect"

	chatv1 "git.xsenth.com/neosenth/vihi-gen-go/chat/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/chat/v1/chatv1connect"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
)

const (
	headerServiceName = "X-Service-Name"
	headerActingUser  = "X-Acting-User-ID"
	headerTargetUser  = "X-Target-User-ID"
	headerUserID      = "X-User-ID"
	headerAuthd       = "X-Authenticated"
)

// ChatClient calls InternalChatService for conversation management (service-to-service).
type ChatClient struct {
	client     chatv1connect.InternalChatServiceClient
	chatClient chatv1connect.ChatServiceClient
	timeout    time.Duration
}

// NewChatClient creates a client for InternalChatService at baseURL.
func NewChatClient(baseURL string, timeout time.Duration) *ChatClient {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	httpClient := &http.Client{Timeout: timeout}
	client := chatv1connect.NewInternalChatServiceClient(
		httpClient,
		strings.TrimRight(baseURL, "/"),
		connect.WithGRPC(),
	)
	chatClient := chatv1connect.NewChatServiceClient(
		httpClient,
		strings.TrimRight(baseURL, "/"),
		connect.WithGRPC(),
	)
	return &ChatClient{
		client:     client,
		chatClient: chatClient,
		timeout:    timeout,
	}
}

// GetOrCreateConversation creates (or retrieves) a direct conversation between two users.
// posterID is the acting user (set via X-User-Id header); bidderID is the other party.
// jobID is optional; when creating a new conversation for a job, pass it so the conversation is tagged.
// Returns the conversation ID.
func (c *ChatClient) GetOrCreateConversation(ctx context.Context, posterID, bidderID string, jobID string) (string, error) {
	reqMsg := &chatv1.GetOrCreateConversationRequest{OtherUserId: bidderID}
	if jobID != "" {
		reqMsg.JobId = &jobID
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, posterID)

	resp, err := c.client.GetOrCreateConversationInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal GetOrCreateConversationInternal: %w", err)
	}
	if resp.Msg.Conversation == nil {
		return "", fmt.Errorf("chat internal GetOrCreateConversationInternal: nil conversation")
	}
	return resp.Msg.Conversation.Id, nil
}

// SendTextMessage sends a text message to a specific recipient in a conversation.
func (c *ChatClient) SendTextMessage(ctx context.Context, conversationID, senderID, recipientID, content string) (string, error) {
	req := connect.NewRequest(&chatv1.SendMessageRequest{
		ConversationId: conversationID,
		Content:        content,
		MessageType:    chatv1.MessageType_MESSAGE_TYPE_TEXT,
	})
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	req.Header().Set(headerTargetUser, recipientID)

	resp, err := c.client.SendMessageInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal SendMessageInternal: %w", err)
	}
	if resp.Msg.Message == nil {
		return "", fmt.Errorf("chat internal SendMessageInternal: nil message")
	}
	return resp.Msg.Message.Id, nil
}

// SendSmartMessage sends a job smart message (MESSAGE_TYPE_SMART) into the conversation.
// smartMessageType is the job proto type name (e.g. "job_card", "hire_confirmation").
// visibleToUserID limits history and realtime to that participant; empty means all participants see the row.
func (c *ChatClient) SendSmartMessage(ctx context.Context, conversationID, senderID, recipientID, smartMessageType, payloadJSON, jobID, visibleToUserID string) (string, error) {
	reqMsg := &chatv1.SendMessageRequest{
		ConversationId:      conversationID,
		Content:             "", // Optional summary; payload carries the data
		MessageType:         chatv1.MessageType_MESSAGE_TYPE_SMART,
		SmartMessageType:    smartMessageType,
		SmartMessagePayload: payloadJSON,
		JobId:               jobID,
	}
	if strings.TrimSpace(visibleToUserID) != "" {
		v := strings.TrimSpace(visibleToUserID)
		reqMsg.VisibleToUserId = &v
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	req.Header().Set(headerTargetUser, recipientID)

	resp, err := c.client.SendMessageInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (smart): %w", err)
	}
	if resp.Msg.Message == nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (smart): nil message")
	}
	return resp.Msg.Message.Id, nil
}

// UpdateSmartMessagePayload merges mergeJSON into chat smart_message_payload (job-service internal auth).
func (c *ChatClient) UpdateSmartMessagePayload(ctx context.Context, conversationID, messageID, mergeJSON string) (*chatv1.Message, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req := connect.NewRequest(&chatv1.UpdateSmartMessagePayloadRequest{
		ConversationId: conversationID,
		MessageId:      messageID,
		MergeJson:      mergeJSON,
	})
	req.Header().Set(headerServiceName, serviceName)
	resp, err := c.client.UpdateSmartMessagePayloadInternal(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat UpdateSmartMessagePayloadInternal: %w", err)
	}
	if resp.Msg.Message == nil {
		return nil, fmt.Errorf("chat UpdateSmartMessagePayloadInternal: nil message")
	}
	return resp.Msg.Message, nil
}

func (c *ChatClient) SendWorkflowMilestone(
	ctx context.Context,
	conversationID, senderID, recipientID, smartMessageType, jobID, workflowInstanceID, visibleToUserID string,
	card *jobv1.WorkflowCard,
) (string, error) {
	reqMsg := &chatv1.SendMessageRequest{
		ConversationId:     conversationID,
		MessageType:        chatv1.MessageType_MESSAGE_TYPE_SMART,
		SmartMessageType:   smartMessageType,
		JobId:              jobID,
		WorkflowInstanceId: workflowInstanceID,
		SmartProjectionKey: card.GetProjectionKey(),
		SmartVersion:       card.GetVersion(),
		SmartCard:          card,
	}
	if strings.TrimSpace(visibleToUserID) != "" {
		v := strings.TrimSpace(visibleToUserID)
		reqMsg.VisibleToUserId = &v
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	if strings.TrimSpace(recipientID) != "" {
		req.Header().Set(headerTargetUser, recipientID)
	}
	resp, err := c.client.SendMessageInternal(ctx, req)
	if err != nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (workflow milestone): %w", err)
	}
	if resp.Msg.Message == nil {
		return "", fmt.Errorf("chat internal SendMessageInternal (workflow milestone): nil message")
	}
	return resp.Msg.Message.Id, nil
}

func (c *ChatClient) UpsertWorkflowCard(
	ctx context.Context,
	conversationID, senderID, recipientID, jobID, workflowInstanceID, projectionKey, visibleToUserID string,
	version int64,
	eventID string,
	card *jobv1.WorkflowCard,
) (*chatv1.Message, error) {
	reqMsg := &chatv1.UpsertSmartCardRequest{
		ConversationId:     conversationID,
		JobId:              jobID,
		WorkflowInstanceId: workflowInstanceID,
		SmartProjectionKey: projectionKey,
		SmartVersion:       version,
		EventId:            strings.TrimSpace(eventID),
		SmartCard:          card,
	}
	if strings.TrimSpace(visibleToUserID) != "" {
		v := strings.TrimSpace(visibleToUserID)
		reqMsg.VisibleToUserId = &v
	}
	req := connect.NewRequest(reqMsg)
	req.Header().Set(headerServiceName, serviceName)
	req.Header().Set(headerActingUser, senderID)
	if strings.TrimSpace(recipientID) != "" {
		req.Header().Set(headerTargetUser, recipientID)
	}
	resp, err := c.client.UpsertSmartCardInternal(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat internal UpsertSmartCardInternal: %w", err)
	}
	if resp.Msg.Message == nil {
		return nil, fmt.Errorf("chat internal UpsertSmartCardInternal: nil message")
	}
	return resp.Msg.Message, nil
}

// InitiateMediaUpload requests a presigned URL in chat-service under user context.
func (c *ChatClient) InitiateMediaUpload(
	ctx context.Context,
	userID string,
	filename string,
	fileSize int64,
	contentType string,
	messageType chatv1.MessageType,
) (*chatv1.InitiateMediaUploadResponse, error) {
	req := connect.NewRequest(&chatv1.InitiateMediaUploadRequest{
		Filename:    filename,
		FileSize:    fileSize,
		ContentType: contentType,
		MessageType: messageType,
	})
	req.Header().Set(headerUserID, userID)
	req.Header().Set(headerAuthd, "true")
	resp, err := c.chatClient.InitiateMediaUpload(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat InitiateMediaUpload: %w", err)
	}
	return resp.Msg, nil
}

// ConfirmMediaUpload confirms upload in chat-service under user context.
func (c *ChatClient) ConfirmMediaUpload(
	ctx context.Context,
	userID string,
	uploadID string,
	etag string,
) (*chatv1.ConfirmMediaUploadResponse, error) {
	req := connect.NewRequest(&chatv1.ConfirmMediaUploadRequest{
		UploadId: uploadID,
		Etag:     etag,
	})
	req.Header().Set(headerUserID, userID)
	req.Header().Set(headerAuthd, "true")
	resp, err := c.chatClient.ConfirmMediaUpload(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("chat ConfirmMediaUpload: %w", err)
	}
	return resp.Msg, nil
}
