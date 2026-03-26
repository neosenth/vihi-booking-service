package handler

import (
	"context"
	"fmt"
	"log"
	"strings"

	"connectrpc.com/connect"
	commonv1 "git.xsenth.com/neosenth/vihi-gen-go/common/v1"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/job/v1/jobv1connect"
	"git.xsenth.com/neosenth/vihi-job-service/internal/middleware"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
)

// Service names for gRPC reflection
const (
	JobServiceName         = jobv1connect.JobServiceName
	InternalJobServiceName = jobv1connect.InternalJobServiceName
)

// Handler constructors matching the generated connect handlers
var (
	NewJobServiceHandler         = jobv1connect.NewJobServiceHandler
	NewInternalJobServiceHandler = jobv1connect.NewInternalJobServiceHandler
)

// ================================================================
// JobHandler — implements JobServiceHandler
// ================================================================

type JobHandler struct {
	jobService *service.JobService
}

func NewJobHandler(jobService *service.JobService) *JobHandler {
	return &JobHandler{jobService: jobService}
}

var _ jobv1connect.JobServiceHandler = (*JobHandler)(nil)

// ================== JOB CRUD ==================

func (h *JobHandler) CreateJob(
	ctx context.Context,
	req *connect.Request[jobv1.CreateJobRequest],
) (*connect.Response[jobv1.CreateJobResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.Title == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if req.Msg.VideoId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if _, err := uuid.Parse(req.Msg.VideoId); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	model := createJobRequestToModel(req.Msg)
	created, err := h.jobService.CreateJob(ctx, userID, model, req.Msg.ReservationId)
	if err != nil {
		log.Printf(
			"[JobCreate] request failed user=%s video=%s reservation_present=%t err=%v",
			userID,
			req.Msg.VideoId,
			req.Msg.ReservationId != "",
			err,
		)
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.CreateJobResponse{
		Job: jobToProto(created),
	}), nil
}

func (h *JobHandler) GetJob(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobRequest],
) (*connect.Response[jobv1.GetJobResponse], error) {
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, err := h.jobService.GetJob(ctx, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetJobResponse{
		Job: jobToProto(job),
	}), nil
}

func (h *JobHandler) UpdateJob(
	ctx context.Context,
	req *connect.Request[jobv1.UpdateJobRequest],
) (*connect.Response[jobv1.UpdateJobResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	// Get existing job first for partial update merge
	existing, err := h.jobService.GetJob(ctx, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	model := updateJobRequestToModel(req.Msg, existing)
	model.ID = jobID

	updated, err := h.jobService.UpdateJob(ctx, userID, model)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.UpdateJobResponse{
		Job: jobToProto(updated),
	}), nil
}

func (h *JobHandler) CancelJob(
	ctx context.Context,
	req *connect.Request[jobv1.CancelJobRequest],
) (*connect.Response[jobv1.CancelJobResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	if err := h.jobService.CancelJob(ctx, userID, jobID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.CancelJobResponse{
		Success: true,
	}), nil
}

func (h *JobHandler) ListMyPostedJobs(
	ctx context.Context,
	req *connect.Request[jobv1.ListMyPostedJobsRequest],
) (*connect.Response[jobv1.ListMyPostedJobsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = jobStatusFromProto(*req.Msg.StatusFilter)
	}

	jobs, total, err := h.jobService.ListMyPostedJobs(ctx, userID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.ListMyPostedJobsResponse{
		Jobs:       jobsToProto(jobs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// ================== BIDDING ==================

func (h *JobHandler) PlaceBid(
	ctx context.Context,
	req *connect.Request[jobv1.PlaceBidRequest],
) (*connect.Response[jobv1.PlaceBidResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	if req.Msg.Amount <= 0 {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	if _, err := uuid.Parse(req.Msg.JobId); err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	model := placeBidRequestToModel(req.Msg)
	bid, quota, err := h.jobService.PlaceBid(ctx, userID, model)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.PlaceBidResponse{
		Bid:   bidToProto(bid),
		Quota: quotaToProto(quota),
	}), nil
}

func (h *JobHandler) WithdrawBid(
	ctx context.Context,
	req *connect.Request[jobv1.WithdrawBidRequest],
) (*connect.Response[jobv1.WithdrawBidResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	bidID, err := uuid.Parse(req.Msg.BidId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	quota, err := h.jobService.WithdrawBid(ctx, userID, bidID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.WithdrawBidResponse{
		Success: true,
		Quota:   quotaToProto(quota),
	}), nil
}

func (h *JobHandler) GetJobBids(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobBidsRequest],
) (*connect.Response[jobv1.GetJobBidsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = bidStatusFromProto(*req.Msg.StatusFilter)
	}

	bids, total, err := h.jobService.GetJobBids(ctx, jobID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetJobBidsResponse{
		Bids:       bidsToProto(bids),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) GetMyBids(
	ctx context.Context,
	req *connect.Request[jobv1.GetMyBidsRequest],
) (*connect.Response[jobv1.GetMyBidsResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	statusFilter := ""
	if req.Msg.StatusFilter != nil {
		statusFilter = bidStatusFromProto(*req.Msg.StatusFilter)
	}

	bids, total, err := h.jobService.GetMyBids(ctx, userID, statusFilter, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetMyBidsResponse{
		Bids:       bidsToProto(bids),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) AcceptBid(
	ctx context.Context,
	req *connect.Request[jobv1.AcceptBidRequest],
) (*connect.Response[jobv1.AcceptBidResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	bidID, err := uuid.Parse(req.Msg.BidId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	bid, err := h.jobService.AcceptBid(ctx, userID, bidID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &jobv1.AcceptBidResponse{
		Bid: bidToProto(bid),
	}
	if bid.ConversationID.Valid {
		resp.ConversationId = bid.ConversationID.UUID.String()
	}

	return connect.NewResponse(resp), nil
}

func (h *JobHandler) RejectBid(
	ctx context.Context,
	req *connect.Request[jobv1.RejectBidRequest],
) (*connect.Response[jobv1.RejectBidResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	bidID, err := uuid.Parse(req.Msg.BidId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	if err := h.jobService.RejectBid(ctx, userID, bidID); err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.RejectBidResponse{
		Success: true,
	}), nil
}

// ================== BID QUOTA ==================

func (h *JobHandler) GetMyBidQuota(
	ctx context.Context,
	req *connect.Request[jobv1.GetMyBidQuotaRequest],
) (*connect.Response[jobv1.GetMyBidQuotaResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quota, err := h.jobService.GetMyBidQuota(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetMyBidQuotaResponse{
		Quota: quotaToProto(quota),
	}), nil
}

func (h *JobHandler) GetMyJobPostingQuota(
	ctx context.Context,
	req *connect.Request[jobv1.GetMyJobPostingQuotaRequest],
) (*connect.Response[jobv1.GetMyJobPostingQuotaResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	quota, err := h.jobService.GetMyJobPostingQuota(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetMyJobPostingQuotaResponse{
		Quota: jobPostingQuotaToProto(quota),
	}), nil
}

func (h *JobHandler) ReserveJobPostSlot(
	ctx context.Context,
	req *connect.Request[jobv1.ReserveJobPostSlotRequest],
) (*connect.Response[jobv1.ReserveJobPostSlotResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	reservation, quota, allowed, err := h.jobService.ReserveJobPostSlot(ctx, userID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &jobv1.ReserveJobPostSlotResponse{
		Allowed: allowed,
		Quota:   jobPostingQuotaToProto(quota),
	}
	if reservation != nil {
		resp.ReservationId = reservation.ID
		resp.ExpiresAt = reservation.ExpiresAt.Unix()
	}
	return connect.NewResponse(resp), nil
}

func (h *JobHandler) ReleaseJobPostSlot(
	ctx context.Context,
	req *connect.Request[jobv1.ReleaseJobPostSlotRequest],
) (*connect.Response[jobv1.ReleaseJobPostSlotResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	if req.Msg.GetReservationId() == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	success, err := h.jobService.ReleaseJobPostSlot(ctx, userID, req.Msg.GetReservationId())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.ReleaseJobPostSlotResponse{Success: success}), nil
}

// ================== HIRING ==================

func (h *JobHandler) HireBidder(
	ctx context.Context,
	req *connect.Request[jobv1.HireBidderRequest],
) (*connect.Response[jobv1.HireBidderResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	bidID, err := uuid.Parse(req.Msg.BidId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, bid, err := h.jobService.HireBidder(ctx, userID, bidID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	resp := &jobv1.HireBidderResponse{
		Job: jobToProto(job),
		Bid: bidToProto(bid),
	}
	if bid.ConversationID.Valid {
		resp.ConversationId = bid.ConversationID.UUID.String()
	}

	return connect.NewResponse(resp), nil
}

func (h *JobHandler) StartJob(
	ctx context.Context,
	req *connect.Request[jobv1.StartJobRequest],
) (*connect.Response[jobv1.StartJobResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, job, order, err := h.jobService.StartJob(ctx, userID, workflowID, jobID, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.StartJobResponse{
		Snapshot: snapshot,
		Job:      jobToProto(job),
		Order:    orderToProto(order),
	}), nil
}

func (h *JobHandler) RequestJobCompletion(
	ctx context.Context,
	req *connect.Request[jobv1.RequestJobCompletionRequest],
) (*connect.Response[jobv1.RequestJobCompletionResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, job, order, err := h.jobService.RequestJobCompletion(ctx, userID, workflowID, jobID, req.Msg.Summary, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.RequestJobCompletionResponse{
		Snapshot: snapshot,
		Job:      jobToProto(job),
		Order:    orderToProto(order),
	}), nil
}

func (h *JobHandler) RequestJobCancellation(
	ctx context.Context,
	req *connect.Request[jobv1.RequestJobCancellationRequest],
) (*connect.Response[jobv1.RequestJobCancellationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	snapshot, job, order, err := h.jobService.RequestJobCancellation(ctx, userID, workflowID, jobID, req.Msg.Reason, req.Msg.ExpectedVersion)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.RequestJobCancellationResponse{
		Snapshot: snapshot,
		Job:      jobToProto(job),
		Order:    orderToProto(order),
	}), nil
}

func (h *JobHandler) ExecuteJobWorkflowAction(
	ctx context.Context,
	req *connect.Request[jobv1.ExecuteJobWorkflowActionRequest],
) (*connect.Response[jobv1.ExecuteJobWorkflowActionResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	workflowID, err := uuid.Parse(req.Msg.WorkflowInstanceId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	var bidID uuid.UUID
	if strings.TrimSpace(req.Msg.BidId) != "" {
		bidID, err = uuid.Parse(req.Msg.BidId)
		if err != nil {
			return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
		}
	}
	snapshot, job, bid, order, reopened, err := h.jobService.ExecuteWorkflowAction(
		ctx,
		userID,
		workflowID,
		jobID,
		bidID,
		req.Msg.ActionType,
		req.Msg.ExpectedVersion,
		req.Msg.HappyCode,
		req.Msg.Reason,
		req.Msg.ReopenJob,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &jobv1.ExecuteJobWorkflowActionResponse{
		Snapshot:  snapshot,
		Reopened:  reopened,
	}
	if job != nil {
		resp.Job = jobToProto(job)
	}
	if bid != nil {
		resp.Bid = bidToProto(bid)
		if bid.ConversationID.Valid {
			resp.ConversationId = bid.ConversationID.UUID.String()
		}
	}
	if order != nil {
		resp.Order = orderToProto(order)
	}
	return connect.NewResponse(resp), nil
}

func (h *JobHandler) AcknowledgeHire(
	ctx context.Context,
	req *connect.Request[jobv1.AcknowledgeHireRequest],
) (*connect.Response[jobv1.AcknowledgeHireResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, order, err := h.jobService.AcknowledgeHire(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.AcknowledgeHireResponse{
		Job:   jobToProto(job),
		Order: orderToProto(order),
	}), nil
}

func (h *JobHandler) IssueHappyCode(
	ctx context.Context,
	req *connect.Request[jobv1.IssueHappyCodeRequest],
) (*connect.Response[jobv1.IssueHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, job, order, err := h.jobService.IssueHappyCode(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.IssueHappyCodeResponse{
		HappyCode: code,
		Job:       jobToProto(job),
		Order:     orderToProto(order),
	}), nil
}

func (h *JobHandler) GetHappyCodeForPoster(
	ctx context.Context,
	req *connect.Request[jobv1.GetHappyCodeForPosterRequest],
) (*connect.Response[jobv1.GetHappyCodeForPosterResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, job, order, err := h.jobService.GetHappyCodeForPoster(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetHappyCodeForPosterResponse{
		HappyCode: code,
		Job:       jobToProto(job),
		Order:     orderToProto(order),
	}), nil
}

func (h *JobHandler) ResendHappyCode(
	ctx context.Context,
	req *connect.Request[jobv1.ResendHappyCodeRequest],
) (*connect.Response[jobv1.ResendHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, order, err := h.jobService.ResendHappyCode(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.ResendHappyCodeResponse{
		Success: true,
		Job:     jobToProto(job),
		Order:   orderToProto(order),
	}), nil
}

func (h *JobHandler) RegenerateHappyCode(
	ctx context.Context,
	req *connect.Request[jobv1.RegenerateHappyCodeRequest],
) (*connect.Response[jobv1.RegenerateHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	code, job, order, err := h.jobService.RegenerateHappyCode(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.RegenerateHappyCodeResponse{
		HappyCode: code,
		Job:       jobToProto(job),
		Order:     orderToProto(order),
	}), nil
}

func (h *JobHandler) CompleteJob(
	ctx context.Context,
	req *connect.Request[jobv1.CompleteJobRequest],
) (*connect.Response[jobv1.CompleteJobResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, err := h.jobService.CompleteJob(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.CompleteJobResponse{
		Job: jobToProto(job),
	}), nil
}

func (h *JobHandler) CompleteJobWithHappyCode(
	ctx context.Context,
	req *connect.Request[jobv1.CompleteJobWithHappyCodeRequest],
) (*connect.Response[jobv1.CompleteJobWithHappyCodeResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, err := h.jobService.CompleteJobWithHappyCode(ctx, userID, jobID, req.Msg.HappyCode)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.CompleteJobWithHappyCodeResponse{
		Job: jobToProto(job),
	}), nil
}

func (h *JobHandler) CancelHiring(
	ctx context.Context,
	req *connect.Request[jobv1.CancelHiringRequest],
) (*connect.Response[jobv1.CancelHiringResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, reopened, err := h.jobService.CancelHiring(ctx, userID, jobID, req.Msg.Reason, req.Msg.ReopenJob)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.CancelHiringResponse{
		Job:      jobToProto(job),
		Reopened: reopened,
	}), nil
}

func (h *JobHandler) WorkerCancelAfterHire(
	ctx context.Context,
	req *connect.Request[jobv1.WorkerCancelAfterHireRequest],
) (*connect.Response[jobv1.WorkerCancelAfterHireResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, err := h.jobService.WorkerCancelAfterHire(ctx, userID, jobID, req.Msg.Reason)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.WorkerCancelAfterHireResponse{
		Job: jobToProto(job),
	}), nil
}

func (h *JobHandler) GetJobOrder(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobOrderRequest],
) (*connect.Response[jobv1.GetJobOrderResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	order, err := h.jobService.GetJobOrderForUser(ctx, userID, jobID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetJobOrderResponse{
		Order: orderToProto(order),
	}), nil
}

func (h *JobHandler) ListMyOrders(
	ctx context.Context,
	req *connect.Request[jobv1.ListMyOrdersRequest],
) (*connect.Response[jobv1.ListMyOrdersResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	status := ""
	if req.Msg.StatusFilter != nil {
		status = orderStatusFromProto(*req.Msg.StatusFilter)
	}
	orders, total, err := h.jobService.ListMyOrders(ctx, userID, status, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.ListMyOrdersResponse{
		Orders:     ordersToProto(orders),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) ListActiveJobsForConversation(
	ctx context.Context,
	req *connect.Request[jobv1.ListActiveJobsForConversationRequest],
) (*connect.Response[jobv1.ListActiveJobsForConversationResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, errutil.ToConnectError(errutil.ErrUnauthorized)
	}
	conversationID, err := uuid.Parse(req.Msg.ConversationId)
	if err != nil || req.Msg.ConversationId == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid conversation_id"))
	}
	entries, err := h.jobService.ListActiveJobsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	workflowItems, err := h.jobService.ListWorkflowItemsForConversation(ctx, userID, conversationID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	items := make([]*jobv1.ChatJobRibbonItem, 0, len(entries))
	for _, e := range entries {
		items = append(items, chatJobRibbonEntryToProto(e))
	}
	return connect.NewResponse(&jobv1.ListActiveJobsForConversationResponse{
		Items:         items,
		WorkflowItems: workflowItems,
	}), nil
}

// ================== SMART MESSAGES ==================

func (h *JobHandler) SendSmartMessage(
	ctx context.Context,
	req *connect.Request[jobv1.SendSmartMessageRequest],
) (*connect.Response[jobv1.SendSmartMessageResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid job_id"))
	}
	conversationID, err := uuid.Parse(req.Msg.ConversationId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid conversation_id"))
	}

	msgType := smartMessageTypeFromProto(req.Msg.Type)
	msg, err := h.jobService.SendSmartMessage(ctx, userID, jobID, conversationID, msgType, req.Msg.PayloadJson)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.SendSmartMessageResponse{
		SmartMessage: smartMessageToProto(msg),
	}), nil
}

func (h *JobHandler) RespondToSmartMessage(
	ctx context.Context,
	req *connect.Request[jobv1.RespondToSmartMessageRequest],
) (*connect.Response[jobv1.RespondToSmartMessageResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	smartMsgID, err := uuid.Parse(req.Msg.SmartMessageId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid smart_message_id"))
	}

	response := smartMessageStatusFromProto(req.Msg.Response)
	if response == "" {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid response status"))
	}

	msg, err := h.jobService.RespondToSmartMessage(ctx, userID, smartMsgID, response)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.RespondToSmartMessageResponse{
		SmartMessage: smartMessageToProto(msg),
	}), nil
}

func (h *JobHandler) GetJobTimeline(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobTimelineRequest],
) (*connect.Response[jobv1.GetJobTimelineResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid job_id"))
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	msgs, total, err := h.jobService.GetJobTimeline(ctx, userID, jobID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetJobTimelineResponse{
		Timeline:   smartMessagesToProto(msgs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// ================== RATINGS ==================

func (h *JobHandler) InitiateReviewMediaUpload(
	ctx context.Context,
	req *connect.Request[jobv1.InitiateReviewMediaUploadRequest],
) (*connect.Response[jobv1.InitiateReviewMediaUploadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	kind := ""
	switch req.Msg.MediaKind {
	case jobv1.ReviewMediaKind_REVIEW_MEDIA_KIND_IMAGE:
		kind = "image"
	case jobv1.ReviewMediaKind_REVIEW_MEDIA_KIND_VIDEO:
		kind = "video"
	default:
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid media_kind"))
	}

	uploadID, uploadURL, headers, expiresAt, err := h.jobService.InitiateReviewMediaUpload(
		ctx,
		userID,
		req.Msg.Filename,
		req.Msg.FileSize,
		req.Msg.ContentType,
		kind,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.InitiateReviewMediaUploadResponse{
		UploadId:  uploadID,
		UploadUrl: uploadURL,
		Headers:   headers,
		ExpiresAt: expiresAt,
	}), nil
}

func (h *JobHandler) ConfirmReviewMediaUpload(
	ctx context.Context,
	req *connect.Request[jobv1.ConfirmReviewMediaUploadRequest],
) (*connect.Response[jobv1.ConfirmReviewMediaUploadResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	mediaURL, thumbnailURL, err := h.jobService.ConfirmReviewMediaUpload(
		ctx,
		userID,
		req.Msg.UploadId,
		req.Msg.Etag,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.ConfirmReviewMediaUploadResponse{
		MediaUrl:     mediaURL,
		ThumbnailUrl: thumbnailURL,
	}), nil
}

func (h *JobHandler) SubmitRating(
	ctx context.Context,
	req *connect.Request[jobv1.SubmitRatingRequest],
) (*connect.Response[jobv1.SubmitRatingResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}

	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid job_id"))
	}

	rating, err := h.jobService.SubmitRating(
		ctx, userID, jobID,
		int(req.Msg.Score), req.Msg.ReviewText,
		req.Msg.PhotoUrls, req.Msg.VideoUrls,
	)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.SubmitRatingResponse{
		Rating: ratingToProto(rating),
	}), nil
}

func (h *JobHandler) GetJobRatings(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobRatingsRequest],
) (*connect.Response[jobv1.GetJobRatingsResponse], error) {
	jobID, err := uuid.Parse(req.Msg.JobId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid job_id"))
	}

	page, pageSize := extractPagination(req.Msg.Pagination)
	ratings, total, err := h.jobService.GetJobRatingsPaginated(ctx, jobID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetJobRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) GetRatingById(
	ctx context.Context,
	req *connect.Request[jobv1.GetRatingByIdRequest],
) (*connect.Response[jobv1.GetRatingByIdResponse], error) {
	userID := middleware.MustGetUserID(ctx)
	if userID == uuid.Nil {
		return nil, connect.NewError(connect.CodeUnauthenticated, errutil.ErrUnauthorized)
	}
	ratingID, err := uuid.Parse(req.Msg.RatingId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	rating, err := h.jobService.GetRatingByID(ctx, userID, ratingID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetRatingByIdResponse{
		Rating: ratingToProto(rating),
	}), nil
}

func (h *JobHandler) GetUserRatings(
	ctx context.Context,
	req *connect.Request[jobv1.GetUserRatingsRequest],
) (*connect.Response[jobv1.GetUserRatingsResponse], error) {
	targetUserID, err := uuid.Parse(req.Msg.UserId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid user_id"))
	}
	page, pageSize := extractPagination(req.Msg.Pagination)
	ratings, total, err := h.jobService.GetUserRatings(ctx, targetUserID, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetUserRatingsResponse{
		Ratings:    ratingsToProto(ratings),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) GetUserRatingSummary(
	ctx context.Context,
	req *connect.Request[jobv1.GetUserRatingSummaryRequest],
) (*connect.Response[jobv1.GetUserRatingSummaryResponse], error) {
	targetUserID, err := uuid.Parse(req.Msg.UserId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, fmt.Errorf("invalid user_id"))
	}

	summary, err := h.jobService.GetUserRatingSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetUserRatingSummaryResponse{
		Summary: userRatingSummaryToProto(summary),
	}), nil
}

// ================== DISCOVERY ==================

func (h *JobHandler) SearchJobs(
	ctx context.Context,
	req *connect.Request[jobv1.SearchJobsRequest],
) (*connect.Response[jobv1.SearchJobsResponse], error) {
	page, pageSize := extractPagination(req.Msg.Pagination)

	jobTypeStr := ""
	if req.Msg.JobType != nil {
		jobTypeStr = jobTypeFromProto(*req.Msg.JobType)
	}
	urgencyStr := ""
	if req.Msg.Urgency != nil {
		urgencyStr = jobUrgencyFromProto(*req.Msg.Urgency)
	}

	var estimatedPriceMin, estimatedPriceMax int64
	if req.Msg.EstimatedPriceMin != nil {
		estimatedPriceMin = *req.Msg.EstimatedPriceMin
	}
	if req.Msg.EstimatedPriceMax != nil {
		estimatedPriceMax = *req.Msg.EstimatedPriceMax
	}

	jobs, total, err := h.jobService.SearchJobs(ctx, req.Msg.Query, req.Msg.Tags, jobTypeStr, urgencyStr, estimatedPriceMin, estimatedPriceMax, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.SearchJobsResponse{
		Jobs:       jobsToProto(jobs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

func (h *JobHandler) GetNearbyJobs(
	ctx context.Context,
	req *connect.Request[jobv1.GetNearbyJobsRequest],
) (*connect.Response[jobv1.GetNearbyJobsResponse], error) {
	page, pageSize := extractPagination(req.Msg.Pagination)

	radiusKm := req.Msg.RadiusKm
	if radiusKm <= 0 {
		radiusKm = 50.0 // default
	}

	jobs, total, err := h.jobService.GetNearbyJobs(ctx, req.Msg.Latitude, req.Msg.Longitude, radiusKm, page, pageSize)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetNearbyJobsResponse{
		Jobs:       jobsToProto(jobs),
		Pagination: createPaginationResponse(page, pageSize, total),
	}), nil
}

// ================== HELPER FUNCTIONS ==================

func extractPagination(p *commonv1.PaginationRequest) (int, int) {
	if p == nil {
		return 1, 20
	}
	page := int(p.Page)
	pageSize := int(p.PageSize)
	if page < 1 {
		page = 1
	}
	if pageSize < 1 {
		pageSize = 20
	}
	if pageSize > 50 {
		pageSize = 50
	}
	return page, pageSize
}

func createPaginationResponse(page, pageSize int, total int64) *commonv1.PaginationResponse {
	totalPages := int32(1)
	if pageSize > 0 && total > 0 {
		totalPages = int32((total + int64(pageSize) - 1) / int64(pageSize))
	}
	return &commonv1.PaginationResponse{
		Page:        int32(page),
		PageSize:    int32(pageSize),
		TotalPages:  totalPages,
		TotalItems:  total,
		HasNext:     int32(page) < totalPages,
		HasPrevious: page > 1,
	}
}

func bidStatusFromProto(s jobv1.BidStatus) string {
	switch s {
	case jobv1.BidStatus_BID_STATUS_PENDING:
		return "pending"
	case jobv1.BidStatus_BID_STATUS_ACCEPTED:
		return "accepted"
	case jobv1.BidStatus_BID_STATUS_REJECTED:
		return "rejected"
	case jobv1.BidStatus_BID_STATUS_WITHDRAWN:
		return "withdrawn"
	case jobv1.BidStatus_BID_STATUS_HIRED:
		return "hired"
	default:
		return ""
	}
}
