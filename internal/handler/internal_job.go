package handler

import (
	"context"

	"connectrpc.com/connect"
	jobv1 "git.xsenth.com/neosenth/vihi-gen-go/job/v1"
	"git.xsenth.com/neosenth/vihi-gen-go/job/v1/jobv1connect"
	"git.xsenth.com/neosenth/vihi-job-service/internal/service"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
)

// InternalJobHandler implements InternalJobService RPC handlers.
// This mirrors the video-service split between public and internal handlers.
type InternalJobHandler struct {
	jobService *service.JobService
}

func NewInternalJobHandler(jobService *service.JobService) *InternalJobHandler {
	return &InternalJobHandler{jobService: jobService}
}

var _ jobv1connect.InternalJobServiceHandler = (*InternalJobHandler)(nil)

func (h *InternalJobHandler) GetJobByContentId(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobByContentIdRequest],
) (*connect.Response[jobv1.GetJobByContentIdResponse], error) {
	contentID, err := uuid.Parse(req.Msg.GetContentId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	job, err := h.jobService.GetJobByContentID(ctx, contentID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.GetJobByContentIdResponse{Job: jobToProto(job)}), nil
}

func (h *InternalJobHandler) BatchGetJobsByContentIds(
	ctx context.Context,
	req *connect.Request[jobv1.BatchGetJobsByContentIdsRequest],
) (*connect.Response[jobv1.BatchGetJobsByContentIdsResponse], error) {
	contentIDs := make([]uuid.UUID, 0, len(req.Msg.ContentIds))
	for _, cid := range req.Msg.ContentIds {
		id, err := uuid.Parse(cid)
		if err != nil {
			continue
		}
		contentIDs = append(contentIDs, id)
	}
	jobsMap, err := h.jobService.BatchGetJobsByContentIDs(ctx, contentIDs)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	result := make(map[string]*jobv1.Job, len(jobsMap))
	for cid, j := range jobsMap {
		result[cid.String()] = jobToProto(j)
	}
	return connect.NewResponse(&jobv1.BatchGetJobsByContentIdsResponse{Jobs: result}), nil
}

func (h *InternalJobHandler) BatchGetBidStatesByBidder(
	ctx context.Context,
	req *connect.Request[jobv1.BatchGetBidStatesByBidderRequest],
) (*connect.Response[jobv1.BatchGetBidStatesByBidderResponse], error) {
	bidderID, err := uuid.Parse(req.Msg.BidderId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	jobIDs := make([]uuid.UUID, 0, len(req.Msg.JobIds))
	for _, jid := range req.Msg.JobIds {
		id, parseErr := uuid.Parse(jid)
		if parseErr != nil {
			continue
		}
		jobIDs = append(jobIDs, id)
	}
	m, err := h.jobService.BatchGetBidStatesByBidder(ctx, jobIDs, bidderID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	out := make(map[string]*jobv1.BidStateByJob, len(m))
	for jobID, bidID := range m {
		out[jobID.String()] = &jobv1.BidStateByJob{
			JobId:  jobID.String(),
			HasBid: bidID != uuid.Nil,
			BidId:  bidID.String(),
		}
	}
	return connect.NewResponse(&jobv1.BatchGetBidStatesByBidderResponse{
		BidStates: out,
	}), nil
}

func (h *InternalJobHandler) ValidateJobPostReservation(
	ctx context.Context,
	req *connect.Request[jobv1.ValidateJobPostReservationRequest],
) (*connect.Response[jobv1.ValidateJobPostReservationResponse], error) {
	if req.Msg.GetReservationId() == "" {
		return connect.NewResponse(&jobv1.ValidateJobPostReservationResponse{
			Valid: false,
		}), nil
	}

	reservation, valid, err := h.jobService.ValidateJobPostReservation(ctx, req.Msg.GetReservationId())
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	resp := &jobv1.ValidateJobPostReservationResponse{
		Valid: valid,
	}
	if reservation != nil {
		resp.UserId = reservation.UserID
		resp.ExpiresAt = reservation.ExpiresAt.Unix()
	}
	return connect.NewResponse(resp), nil
}

func (h *InternalJobHandler) ListMyPostedJobs(
	ctx context.Context,
	req *connect.Request[jobv1.ListMyPostedJobsInternalRequest],
) (*connect.Response[jobv1.ListMyPostedJobsResponse], error) {
	userID, err := uuid.Parse(req.Msg.GetUserId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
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

func (h *InternalJobHandler) ListMyOrders(
	ctx context.Context,
	req *connect.Request[jobv1.ListMyOrdersInternalRequest],
) (*connect.Response[jobv1.ListMyOrdersResponse], error) {
	userID, err := uuid.Parse(req.Msg.GetUserId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	page, pageSize := extractPagination(req.Msg.GetPagination())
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

func (h *InternalJobHandler) BatchGetJobsByJobIds(
	ctx context.Context,
	req *connect.Request[jobv1.BatchGetJobsByJobIdsRequest],
) (*connect.Response[jobv1.BatchGetJobsByJobIdsResponse], error) {
	jobIDs := make([]uuid.UUID, 0, len(req.Msg.JobIds))
	for _, jid := range req.Msg.JobIds {
		id, err := uuid.Parse(jid)
		if err != nil {
			continue
		}
		jobIDs = append(jobIDs, id)
	}
	jobsMap, err := h.jobService.BatchGetJobsByJobIDs(ctx, jobIDs)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	result := make(map[string]*jobv1.Job, len(jobsMap))
	for jid, j := range jobsMap {
		result[jid.String()] = jobToProto(j)
	}
	return connect.NewResponse(&jobv1.BatchGetJobsByJobIdsResponse{
		Jobs: result,
	}), nil
}

func (h *InternalJobHandler) CanArchiveContent(
	ctx context.Context,
	req *connect.Request[jobv1.CanArchiveContentRequest],
) (*connect.Response[jobv1.CanArchiveContentResponse], error) {
	contentID, err := uuid.Parse(req.Msg.GetContentId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	actorID, err := uuid.Parse(req.Msg.GetActorId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	allowed, reasonCode, message, err := h.jobService.CanArchiveContent(ctx, contentID, actorID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.CanArchiveContentResponse{
		Allowed:    allowed,
		ReasonCode: reasonCode,
		Message:    message,
	}), nil
}

func (h *InternalJobHandler) CanBlockUsers(
	ctx context.Context,
	req *connect.Request[jobv1.CanBlockUsersRequest],
) (*connect.Response[jobv1.CanBlockUsersResponse], error) {
	blockerID, err := uuid.Parse(req.Msg.GetBlockerId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	blockedID, err := uuid.Parse(req.Msg.GetBlockedId())
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}
	allowed, reasonCode, message, err := h.jobService.CanBlockUsers(ctx, blockerID, blockedID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}
	return connect.NewResponse(&jobv1.CanBlockUsersResponse{
		Allowed:    allowed,
		ReasonCode: reasonCode,
		Message:    message,
	}), nil
}
