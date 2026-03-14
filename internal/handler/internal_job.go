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

func (h *InternalJobHandler) GetJobByVideoId(
	ctx context.Context,
	req *connect.Request[jobv1.GetJobByVideoIdRequest],
) (*connect.Response[jobv1.GetJobByVideoIdResponse], error) {
	videoID, err := uuid.Parse(req.Msg.VideoId)
	if err != nil {
		return nil, connect.NewError(connect.CodeInvalidArgument, errutil.ErrInvalidInput)
	}

	job, err := h.jobService.GetJobByVideoID(ctx, videoID)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	return connect.NewResponse(&jobv1.GetJobByVideoIdResponse{
		Job: jobToProto(job),
	}), nil
}

func (h *InternalJobHandler) BatchGetJobsByVideoIds(
	ctx context.Context,
	req *connect.Request[jobv1.BatchGetJobsByVideoIdsRequest],
) (*connect.Response[jobv1.BatchGetJobsByVideoIdsResponse], error) {
	videoIDs := make([]uuid.UUID, 0, len(req.Msg.VideoIds))
	for _, vid := range req.Msg.VideoIds {
		id, err := uuid.Parse(vid)
		if err != nil {
			continue // skip invalid IDs
		}
		videoIDs = append(videoIDs, id)
	}

	jobsMap, err := h.jobService.BatchGetJobsByVideoIDs(ctx, videoIDs)
	if err != nil {
		return nil, errutil.ToConnectError(err)
	}

	result := make(map[string]*jobv1.Job, len(jobsMap))
	for vid, j := range jobsMap {
		result[vid.String()] = jobToProto(j)
	}

	return connect.NewResponse(&jobv1.BatchGetJobsByVideoIdsResponse{
		Jobs: result,
	}), nil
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
