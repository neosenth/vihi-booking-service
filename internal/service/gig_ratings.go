package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"strings"
	"time"

	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	s3storage "git.xsenth.com/neosenth/vihi-gig-service/pkg/s3"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
)

// ==================== RATINGS ====================

type reviewUploadSession struct {
	UploadID    string `json:"upload_id"`
	UserID      string `json:"user_id"`
	S3Key       string `json:"s3_key"`
	S3Bucket    string `json:"s3_bucket"`
	FileSize    int64  `json:"file_size"`
	ContentType string `json:"content_type"`
	MediaKind   string `json:"media_kind"`
	AssetRole   string `json:"asset_role"`
}

type ReviewUploadAssetSpec struct {
	Filename    string
	FileSize    int64
	ContentType string
}

const (
	reviewUploadSessionTTL         = 24 * time.Hour
	reviewConfirmedUploadTTL       = 24 * time.Hour
	reviewEditDeleteWindow         = 7 * 24 * time.Hour
	reviewUploadAssetRoleSource    = "source"
	reviewUploadAssetRoleThumbnail = "thumbnail"
)

func (s *GigService) reviewUploadSessionKey(uploadID string) string {
	return fmt.Sprintf("%s:review_upload_session:%s", s.cfg.Redis.KeyPrefix, uploadID)
}

func (s *GigService) InitiateReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	sourceSpec ReviewUploadAssetSpec,
	thumbnailSpec ReviewUploadAssetSpec,
	mediaKind string,
) (*s3storage.PresignedUploadResult, *s3storage.PresignedUploadResult, error) {
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	if kind != models.ReviewMediaKindImage && kind != models.ReviewMediaKindVideo {
		return nil, nil, errutil.ErrInvalidInput
	}
	if err := validateReviewUploadSpec(
		sourceSpec.Filename,
		sourceSpec.FileSize,
		sourceSpec.ContentType,
		kind,
		reviewUploadAssetRoleSource,
	); err != nil {
		return nil, nil, err
	}
	if err := validateReviewUploadSpec(
		thumbnailSpec.Filename,
		thumbnailSpec.FileSize,
		thumbnailSpec.ContentType,
		kind,
		reviewUploadAssetRoleThumbnail,
	); err != nil {
		return nil, nil, err
	}
	if s.s3Client == nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}

	sourceTarget, err := s.s3Client.GenerateReviewMediaUploadURL(
		ctx,
		sourceSpec.ContentType,
		sourceSpec.Filename,
		kind,
		reviewUploadAssetRoleSource,
	)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "initiate review source upload")
	}
	thumbnailTarget, err := s.s3Client.GenerateReviewMediaUploadURL(
		ctx,
		thumbnailSpec.ContentType,
		thumbnailSpec.Filename,
		kind,
		reviewUploadAssetRoleThumbnail,
	)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrUnavailable, "initiate review thumbnail upload")
	}

	if err := s.storeReviewUploadSession(ctx, userID, sourceTarget, sourceSpec.ContentType, kind, reviewUploadAssetRoleSource, sourceSpec.FileSize); err != nil {
		return nil, nil, err
	}
	if err := s.storeReviewUploadSession(ctx, userID, thumbnailTarget, thumbnailSpec.ContentType, kind, reviewUploadAssetRoleThumbnail, thumbnailSpec.FileSize); err != nil {
		_ = s.redisClient.Del(ctx, s.reviewUploadSessionKey(sourceTarget.UploadID)).Err()
		return nil, nil, err
	}
	return sourceTarget, thumbnailTarget, nil
}

func (s *GigService) storeReviewUploadSession(
	ctx context.Context,
	userID uuid.UUID,
	target *s3storage.PresignedUploadResult,
	contentType string,
	mediaKind string,
	assetRole string,
	fileSize int64,
) error {
	session := reviewUploadSession{
		UploadID:    target.UploadID,
		UserID:      userID.String(),
		S3Key:       target.S3Key,
		S3Bucket:    target.S3Bucket,
		FileSize:    fileSize,
		ContentType: strings.TrimSpace(contentType),
		MediaKind:   mediaKind,
		AssetRole:   assetRole,
	}
	raw, err := json.Marshal(session)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "encode review upload session")
	}
	if err := s.redisClient.Set(ctx, s.reviewUploadSessionKey(target.UploadID), raw, reviewUploadSessionTTL).Err(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "store review upload session")
	}
	return nil
}

func (s *GigService) ConfirmReviewMediaUpload(
	ctx context.Context,
	userID uuid.UUID,
	mediaKind string,
	sourceUploadID string,
	sourceEtag string,
	thumbnailUploadID string,
	thumbnailEtag string,
) (*models.ConfirmedReviewUpload, error) {
	kind := strings.ToLower(strings.TrimSpace(mediaKind))
	sourceUploadID = strings.TrimSpace(sourceUploadID)
	sourceEtag = strings.Trim(strings.TrimSpace(sourceEtag), "\"")
	thumbnailUploadID = strings.TrimSpace(thumbnailUploadID)
	thumbnailEtag = strings.Trim(strings.TrimSpace(thumbnailEtag), "\"")
	if kind != models.ReviewMediaKindImage && kind != models.ReviewMediaKindVideo {
		return nil, errutil.ErrInvalidInput
	}
	if sourceUploadID == "" || sourceEtag == "" || thumbnailUploadID == "" || thumbnailEtag == "" {
		return nil, errutil.ErrInvalidInput
	}
	if s.s3Client == nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "review media storage unavailable")
	}

	sourceSession, err := s.loadReviewUploadSession(ctx, sourceUploadID)
	if err != nil {
		return nil, err
	}
	thumbnailSession, err := s.loadReviewUploadSession(ctx, thumbnailUploadID)
	if err != nil {
		return nil, err
	}
	if sourceSession.UserID != userID.String() || thumbnailSession.UserID != userID.String() {
		return nil, errutil.ErrForbidden
	}
	if sourceSession.MediaKind != kind || thumbnailSession.MediaKind != kind {
		return nil, errutil.ErrInvalidInput
	}
	if sourceSession.AssetRole != reviewUploadAssetRoleSource || thumbnailSession.AssetRole != reviewUploadAssetRoleThumbnail {
		return nil, errutil.ErrInvalidInput
	}
	sourceObject, err := s.s3Client.HeadObject(ctx, sourceSession.S3Bucket, sourceSession.S3Key)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "uploaded review source not found")
	}
	thumbnailObject, err := s.s3Client.HeadObject(ctx, thumbnailSession.S3Bucket, thumbnailSession.S3Key)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrUnavailable, "uploaded review thumbnail not found")
	}
	if err := validateConfirmedReviewUploadObject(sourceSession, sourceObject.ContentType, sourceObject.ContentLength, sourceObject.ETag, sourceEtag); err != nil {
		return nil, err
	}
	if err := validateConfirmedReviewUploadObject(thumbnailSession, thumbnailObject.ContentType, thumbnailObject.ContentLength, thumbnailObject.ETag, thumbnailEtag); err != nil {
		return nil, err
	}

	confirmed := &models.ConfirmedReviewUpload{
		OwnerUserID:  userID,
		MediaKind:    kind,
		SourceURL:    s.getCDNURL(sourceSession.S3Key, ""),
		ThumbnailURL: s.getCDNURL(thumbnailSession.S3Key, ""),
		MimeType:     sourceSession.ContentType,
	}
	if confirmed.SourceURL == "" || confirmed.ThumbnailURL == "" {
		return nil, errutil.WrapError(errutil.ErrInternal, "build review media URLs")
	}
	if err := s.ratingRepo.CreateConfirmedUpload(ctx, confirmed); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create confirmed review upload")
	}
	_ = s.redisClient.Del(ctx, s.reviewUploadSessionKey(sourceUploadID), s.reviewUploadSessionKey(thumbnailUploadID)).Err()
	return confirmed, nil
}

func validateConfirmedReviewUploadObject(
	session *reviewUploadSession,
	objectContentType *string,
	objectSize *int64,
	objectETag *string,
	providedETag string,
) error {
	if session == nil {
		return errutil.ErrInvalidInput
	}
	normalizedProvidedETag := strings.Trim(strings.TrimSpace(providedETag), "\"")
	normalizedObjectETag := strings.Trim(strings.TrimSpace(derefString(objectETag)), "\"")
	if normalizedProvidedETag == "" || normalizedObjectETag == "" || normalizedProvidedETag != normalizedObjectETag {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload etag mismatch")
	}

	size := derefInt64(objectSize)
	if size <= 0 || size > maxReviewMediaFileSize {
		return errutil.ErrInvalidInput
	}
	if session.FileSize > 0 && size != session.FileSize {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload size mismatch")
	}

	contentType := normalizeReviewUploadContentType(derefString(objectContentType))
	if err := validateReviewUploadSpec(
		"uploaded-object",
		size,
		contentType,
		session.MediaKind,
		session.AssetRole,
	); err != nil {
		return err
	}
	if expected := normalizeReviewUploadContentType(session.ContentType); expected != "" && contentType != expected {
		return errutil.WrapError(errutil.ErrInvalidInput, "review upload content type mismatch")
	}
	return nil
}

func normalizeReviewUploadContentType(contentType string) string {
	contentType = strings.ToLower(strings.TrimSpace(contentType))
	if idx := strings.Index(contentType, ";"); idx >= 0 {
		contentType = strings.TrimSpace(contentType[:idx])
	}
	switch contentType {
	case "image/jpg":
		return "image/jpeg"
	case "image/heic-sequence", "image/heif-sequence":
		return "image/heic"
	case "video/x-m4v":
		return "video/mp4"
	default:
		return contentType
	}
}

func derefString(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func (s *GigService) loadReviewUploadSession(ctx context.Context, uploadID string) (*reviewUploadSession, error) {
	data, err := s.redisClient.Get(ctx, s.reviewUploadSessionKey(uploadID)).Bytes()
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInvalidInput, "upload session expired or not found")
	}
	var session reviewUploadSession
	if err := json.Unmarshal(data, &session); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "decode upload session")
	}
	return &session, nil
}

// SubmitRating creates a new rating for a completed gig.
func (s *GigService) SubmitRating(
	ctx context.Context,
	userID uuid.UUID,
	gigID uuid.UUID,
	score int,
	reviewText string,
	confirmedUploadIDs []string,
) (*models.Rating, error) {
	start := time.Now()
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Gig.ReviewMaxTextLength {
		return nil, errutil.ErrInvalidInput
	}

	gig, err := s.gigRepo.GetByID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig")
	}
	if gig == nil {
		return nil, errutil.ErrNotFound
	}
	if gig.Status != models.GigStatusCompleted {
		return nil, errutil.ErrGigNotCompleted
	}

	raterRole, ratedUserID, err := deriveRatingParticipants(gig, userID)
	if err != nil {
		return nil, err
	}

	exists, err := s.ratingRepo.ExistsByGigAndRater(ctx, gigID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "check existing rating")
	}
	if exists {
		return nil, errutil.ErrAlreadyRated
	}

	reviewRateReservedAt := time.Now().UTC()
	if err := s.enforceReviewRateLimit(ctx, userID); err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			s.releaseReviewRateLimit(ctx, userID, reviewRateReservedAt)
		}
	}()

	workflow, err := s.workflowRepo.GetLatestByGigID(ctx, gigID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load latest workflow")
	}
	if workflow == nil {
		return nil, errutil.ErrNotFound
	}
	quote, err := s.quoteRepo.GetByID(ctx, workflow.QuoteID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load workflow quote")
	}
	if quote == nil {
		return nil, errutil.ErrNotFound
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin rating tx")
	}
	defer tx.Rollback()

	rating := &models.Rating{
		GigID:       uuid.NullUUID{UUID: gigID, Valid: true},
		RaterID:     userID,
		RatedUserID: ratedUserID,
		RaterRole:   raterRole,
		Score:       score,
	}
	if reviewText != "" {
		rating.ReviewText = sql.NullString{String: reviewText, Valid: true}
	}

	created, err := s.ratingRepo.CreateTx(ctx, tx, rating)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "create rating")
	}
	if err := s.attachConfirmedUploadsToRatingTx(ctx, tx, created.ID, userID, confirmedUploadIDs); err != nil {
		return nil, err
	}

	next := *workflow
	now := time.Now().UTC()
	switch userID {
	case workflow.ClientID:
		next.ClientReviewSubmittedAt = makeNullTime(now)
	case workflow.ProID:
		next.ProReviewSubmittedAt = makeNullTime(now)
	}
	updatedWorkflow, err := s.workflowRepo.UpdateStateTx(ctx, tx, workflow.ID, workflow.Version, &next)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update workflow rating projection state")
	}
	if updatedWorkflow == nil {
		return nil, errutil.ErrWorkflowVersionConflict
	}
	if err := s.enqueueWorkflowProjectionTx(ctx, tx, workflowProjectionIntent{
		EventType: workflowEventTypeReviewStatusUpdated,
		ActorID:   userID,
		Workflow:  updatedWorkflow,
		Gig:       gig,
		Quote:     quote,
	}); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "enqueue rating projection")
	}

	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating tx")
	}
	committed = true

	stored, err := s.ratingRepo.GetByID(ctx, created.ID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "reload created rating")
	}
	if stored == nil {
		return nil, errutil.ErrNotFound
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{stored})
	log.Printf(
		"[Rating] user=%s role=%s rated_user=%s gig=%s score=%d attachments=%d elapsed_ms=%d",
		userID, raterRole, ratedUserID, gigID, score, len(confirmedUploadIDs), time.Since(start).Milliseconds(),
	)
	return stored, nil
}

func (s *GigService) UpdateRating(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
	score int,
	reviewText string,
	confirmedUploadIDs []string,
	replaceMedia bool,
) (*models.Rating, error) {
	if score < 1 || score > 5 {
		return nil, errutil.ErrInvalidScore
	}
	reviewText = strings.TrimSpace(reviewText)
	if len(reviewText) > s.cfg.Gig.ReviewMaxTextLength {
		return nil, errutil.ErrInvalidInput
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin update rating tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load rating for update")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	if rating.RaterID != userID {
		return nil, errutil.ErrForbidden
	}
	if !canManageRating(rating.CreatedAt) {
		return nil, errutil.WrapError(errutil.ErrForbidden, "review edit window expired")
	}

	reviewNull := sql.NullString{}
	if reviewText != "" {
		reviewNull = sql.NullString{String: reviewText, Valid: true}
	}
	updated, err := s.ratingRepo.UpdateTx(ctx, tx, ratingID, score, reviewNull)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "update rating")
	}
	if updated == nil {
		return nil, errutil.ErrNotFound
	}
	if replaceMedia {
		if err := s.attachConfirmedUploadsToRatingTx(ctx, tx, ratingID, userID, confirmedUploadIDs); err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit update rating tx")
	}

	stored, err := s.ratingRepo.GetByID(ctx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "reload updated rating")
	}
	if stored == nil {
		return nil, errutil.ErrNotFound
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{stored})
	return stored, nil
}

func (s *GigService) DeleteRating(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
) error {
	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "begin delete rating tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "load rating for delete")
	}
	if rating == nil {
		return errutil.ErrNotFound
	}
	if rating.RaterID != userID {
		return errutil.ErrForbidden
	}
	if !canManageRating(rating.CreatedAt) {
		return errutil.WrapError(errutil.ErrForbidden, "review delete window expired")
	}
	deleted, err := s.ratingRepo.SoftDeleteTx(ctx, tx, ratingID, userID)
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, "delete rating")
	}
	if !deleted {
		return errutil.ErrNotFound
	}
	if err := tx.Commit(); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "commit delete rating tx")
	}
	return nil
}

func (s *GigService) SetRatingFeedback(
	ctx context.Context,
	userID uuid.UUID,
	ratingID uuid.UUID,
	vote string,
) (*models.RatingFeedbackSummary, error) {
	normalizedVote, err := normalizeRatingFeedbackVote(vote)
	if err != nil {
		return nil, err
	}

	tx, err := s.quoteRepo.BeginTx(ctx)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "begin rating feedback tx")
	}
	defer tx.Rollback()

	rating, err := s.ratingRepo.GetByIDForUpdateTx(ctx, tx, ratingID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "load rating for feedback")
	}
	if rating == nil {
		return nil, errutil.ErrNotFound
	}
	if rating.RaterID == userID {
		return nil, errutil.ErrForbidden
	}

	feedback, err := s.ratingRepo.SetFeedbackVoteTx(ctx, tx, ratingID, userID, normalizedVote)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "set rating feedback")
	}
	if err := tx.Commit(); err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "commit rating feedback tx")
	}
	return feedback, nil
}

// GetGigRatings returns all ratings for a specific gig.
func (s *GigService) GetGigRatings(ctx context.Context, viewerID uuid.UUID, gigID uuid.UUID) ([]*models.Rating, error) {
	ratings, _, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, 1, defaultReviewPageSize)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
	return ratings, nil
}

// GetGigRatingsPaginated returns paginated ratings for a gig.
func (s *GigService) GetGigRatingsPaginated(
	ctx context.Context,
	viewerID uuid.UUID,
	gigID uuid.UUID,
	page int,
	pageSize int,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByGigIDPaginated(ctx, gigID, page, pageSize)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get gig ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
	return ratings, total, nil
}

// GetUserRatings returns paginated ratings received by a user.
func (s *GigService) GetUserRatings(
	ctx context.Context,
	viewerID uuid.UUID,
	targetUserID uuid.UUID,
	page int,
	pageSize int,
	reviewsOnly bool,
	sortOrder string,
) ([]*models.Rating, int64, error) {
	ratings, total, err := s.ratingRepo.GetByRatedUserIDPaginated(
		ctx,
		targetUserID,
		page,
		pageSize,
		reviewsOnly,
		sortOrder,
	)
	if err != nil {
		return nil, 0, errutil.WrapError(errutil.ErrInternal, "get user ratings")
	}
	s.enrichRatingsForViewer(ctx, viewerID, ratings)
	return ratings, total, nil
}

// GetUserRatingSummary returns an aggregated rating summary for a user.
func (s *GigService) GetUserRatingSummary(ctx context.Context, targetUserID uuid.UUID) (*models.UserRatingSummary, error) {
	summary, err := s.ratingRepo.GetUserRatingSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get user rating summary")
	}
	return summary, nil
}

// GetUserGigSummary returns aggregated posted/completed gig counts for a user profile.
func (s *GigService) GetUserGigSummary(ctx context.Context, targetUserID uuid.UUID) (*models.UserGigSummary, error) {
	summary, err := s.gigRepo.GetUserGigSummary(ctx, targetUserID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get user gig summary")
	}
	return summary, nil
}

func (s *GigService) GetMyReviewForGig(ctx context.Context, userID uuid.UUID, gigID uuid.UUID) (*models.Rating, error) {
	rating, err := s.ratingRepo.GetByGigAndRater(ctx, gigID, userID)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, "get my review for gig")
	}
	if rating == nil {
		return nil, nil
	}
	s.enrichRatingsForViewer(ctx, userID, []*models.Rating{rating})
	return rating, nil
}

func (s *GigService) enrichRatingsForViewer(ctx context.Context, viewerID uuid.UUID, ratings []*models.Rating) {
	s.attachRaterSummaries(ctx, ratings)
	s.attachViewerRatingState(ctx, viewerID, ratings)
}

func (s *GigService) attachRaterSummaries(ctx context.Context, ratings []*models.Rating) {
	if len(ratings) == 0 || s.userClient == nil {
		return
	}

	seen := make(map[uuid.UUID]struct{}, len(ratings))
	userIDs := make([]uuid.UUID, 0, len(ratings))
	for _, rating := range ratings {
		if rating == nil || rating.RaterID == uuid.Nil {
			continue
		}
		if _, ok := seen[rating.RaterID]; ok {
			continue
		}
		seen[rating.RaterID] = struct{}{}
		userIDs = append(userIDs, rating.RaterID)
	}
	if len(userIDs) == 0 {
		return
	}

	users, err := s.userClient.BatchGetUsers(ctx, userIDs)
	if err != nil {
		log.Printf("[Rating] WARNING: batch user lookup for raters failed: %v", err)
		return
	}

	for _, rating := range ratings {
		if rating == nil {
			continue
		}
		summary := users[rating.RaterID]
		if summary == nil {
			continue
		}
		rating.Rater = &models.RatingUserSummary{
			UserID:      summary.ID,
			Username:    strings.TrimSpace(summary.Username),
			DisplayName: strings.TrimSpace(summary.DisplayName),
			AvatarURL:   strings.TrimSpace(summary.AvatarURL),
		}
	}
}

func (s *GigService) attachViewerRatingState(ctx context.Context, viewerID uuid.UUID, ratings []*models.Rating) {
	if len(ratings) == 0 {
		return
	}

	ratingIDs := make([]uuid.UUID, 0, len(ratings))
	for _, rating := range ratings {
		if rating == nil || rating.ID == uuid.Nil {
			continue
		}
		ratingIDs = append(ratingIDs, rating.ID)
	}

	viewerVotes, err := s.ratingRepo.GetViewerVotesForRatings(ctx, viewerID, ratingIDs)
	if err != nil {
		log.Printf("[Rating] WARNING: load viewer rating votes failed: %v", err)
		viewerVotes = map[uuid.UUID]string{}
	}

	for _, rating := range ratings {
		if rating == nil {
			continue
		}
		viewerVote := viewerVotes[rating.ID]
		rating.Feedback = &models.RatingFeedbackSummary{
			HelpfulCount:    rating.HelpfulCount,
			NotHelpfulCount: rating.NotHelpfulCount,
			ViewerVote:      viewerVote,
		}
		rating.ViewerPermission = &models.RatingViewerPermissions{
			CanEdit:   viewerID == rating.RaterID && canManageRating(rating.CreatedAt),
			CanDelete: viewerID == rating.RaterID && canManageRating(rating.CreatedAt),
			CanVote:   viewerID != uuid.Nil && viewerID != rating.RaterID,
			CanReport: viewerID != uuid.Nil && viewerID != rating.RaterID,
		}
	}
}

func deriveRatingParticipants(gig *models.Gig, userID uuid.UUID) (string, uuid.UUID, error) {
	if gig == nil {
		return "", uuid.Nil, errutil.ErrNotFound
	}
	if gig.ClientID == userID {
		if !gig.HiredUserID.Valid {
			return "", uuid.Nil, errutil.ErrNotParticipant
		}
		return models.RaterRoleClient, gig.HiredUserID.UUID, nil
	}
	if gig.HiredUserID.Valid && gig.HiredUserID.UUID == userID {
		return models.RaterRolePro, gig.ClientID, nil
	}
	return "", uuid.Nil, errutil.ErrNotParticipant
}

func validateReviewUploadSpec(
	filename string,
	fileSize int64,
	contentType string,
	mediaKind string,
	assetRole string,
) error {
	filename = strings.TrimSpace(filename)
	contentType = normalizeReviewUploadContentType(contentType)
	if filename == "" || fileSize <= 0 || contentType == "" {
		return errutil.ErrInvalidInput
	}
	switch assetRole {
	case reviewUploadAssetRoleSource:
		if fileSize > maxReviewMediaFileSize {
			return errutil.ErrInvalidInput
		}
		switch mediaKind {
		case models.ReviewMediaKindImage:
			if !isAllowedReviewImageContentType(contentType) {
				return errutil.ErrInvalidInput
			}
		case models.ReviewMediaKindVideo:
			if !isAllowedReviewVideoContentType(contentType) {
				return errutil.ErrInvalidInput
			}
		default:
			return errutil.ErrInvalidInput
		}
	case reviewUploadAssetRoleThumbnail:
		if fileSize > maxReviewThumbnailFileSize || !isAllowedReviewThumbnailContentType(contentType) {
			return errutil.ErrInvalidInput
		}
	default:
		return errutil.ErrInvalidInput
	}
	return nil
}

func isAllowedReviewImageContentType(contentType string) bool {
	switch contentType {
	case "image/jpeg", "image/png", "image/webp", "image/heic", "image/heif":
		return true
	default:
		return false
	}
}

func isAllowedReviewVideoContentType(contentType string) bool {
	switch contentType {
	case "video/mp4", "video/quicktime", "video/webm":
		return true
	default:
		return false
	}
}

func isAllowedReviewThumbnailContentType(contentType string) bool {
	switch contentType {
	case "image/jpeg", "image/png", "image/webp":
		return true
	default:
		return false
	}
}

func (s *GigService) attachConfirmedUploadsToRatingTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ratingID uuid.UUID,
	ownerUserID uuid.UUID,
	confirmedUploadIDs []string,
) error {
	media, uploadUUIDs, err := s.resolveConfirmedUploadsForAttachTx(ctx, tx, ownerUserID, confirmedUploadIDs)
	if err != nil {
		return err
	}
	if err := s.ratingRepo.ReplaceMediaTx(ctx, tx, ratingID, media); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "replace review media")
	}
	if err := s.ratingRepo.MarkConfirmedUploadsConsumedTx(ctx, tx, uploadUUIDs, ratingID); err != nil {
		return errutil.WrapError(errutil.ErrInternal, "consume review uploads")
	}
	return nil
}

func (s *GigService) resolveConfirmedUploadsForAttachTx(
	ctx context.Context,
	tx *sqlx.Tx,
	ownerUserID uuid.UUID,
	confirmedUploadIDs []string,
) ([]*models.ReviewMedia, []uuid.UUID, error) {
	if len(confirmedUploadIDs) == 0 {
		return []*models.ReviewMedia{}, []uuid.UUID{}, nil
	}

	uploadUUIDs := make([]uuid.UUID, 0, len(confirmedUploadIDs))
	seen := make(map[uuid.UUID]struct{}, len(confirmedUploadIDs))
	for _, raw := range confirmedUploadIDs {
		parsed, err := uuid.Parse(strings.TrimSpace(raw))
		if err != nil {
			return nil, nil, errutil.ErrInvalidInput
		}
		if _, ok := seen[parsed]; ok {
			return nil, nil, errutil.ErrInvalidInput
		}
		seen[parsed] = struct{}{}
		uploadUUIDs = append(uploadUUIDs, parsed)
	}

	uploadsByID, err := s.ratingRepo.GetConfirmedUploadsForUpdateTx(ctx, tx, uploadUUIDs)
	if err != nil {
		return nil, nil, errutil.WrapError(errutil.ErrInternal, "load confirmed review uploads")
	}
	if len(uploadsByID) != len(uploadUUIDs) {
		return nil, nil, errutil.ErrInvalidInput
	}

	imageCount := 0
	videoCount := 0
	media := make([]*models.ReviewMedia, 0, len(uploadUUIDs))
	for index, uploadID := range uploadUUIDs {
		upload := uploadsByID[uploadID]
		if upload == nil || upload.OwnerUserID != ownerUserID {
			return nil, nil, errutil.ErrForbidden
		}
		if time.Since(upload.CreatedAt) > reviewConfirmedUploadTTL {
			return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "review upload expired")
		}
		if upload.ConsumedByRatingID.Valid {
			return nil, nil, errutil.WrapError(errutil.ErrInvalidInput, "review upload already consumed")
		}
		switch upload.MediaKind {
		case models.ReviewMediaKindImage:
			imageCount++
		case models.ReviewMediaKindVideo:
			videoCount++
		default:
			return nil, nil, errutil.ErrInvalidInput
		}
		media = append(media, &models.ReviewMedia{
			Kind:         upload.MediaKind,
			SourceURL:    strings.TrimSpace(upload.SourceURL),
			ThumbnailURL: strings.TrimSpace(upload.ThumbnailURL),
			MimeType:     strings.TrimSpace(upload.MimeType),
			Width:        upload.Width,
			Height:       upload.Height,
			DurationMs:   upload.DurationMs,
			SortOrder:    index,
		})
	}
	if imageCount > s.cfg.Gig.ReviewMaxPhotos || videoCount > s.cfg.Gig.ReviewMaxVideos {
		return nil, nil, errutil.ErrInvalidInput
	}
	return media, uploadUUIDs, nil
}

func normalizeRatingFeedbackVote(vote string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(vote)) {
	case "":
		return "", nil
	case models.RatingFeedbackVoteHelpful:
		return models.RatingFeedbackVoteHelpful, nil
	case models.RatingFeedbackVoteNotHelpful:
		return models.RatingFeedbackVoteNotHelpful, nil
	default:
		return "", errutil.ErrInvalidInput
	}
}

func canManageRating(createdAt time.Time) bool {
	return time.Since(createdAt) <= reviewEditDeleteWindow
}
