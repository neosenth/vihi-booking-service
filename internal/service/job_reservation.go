package service

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"time"

	"git.xsenth.com/neosenth/vihi-job-service/internal/models"
	"git.xsenth.com/neosenth/vihi-job-service/pkg/errutil"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const reservationConsumedTTL = 24 * time.Hour

func (s *JobService) GetMyJobPostingQuota(ctx context.Context, userID uuid.UUID) (*models.JobPostingQuota, error) {
	return s.computeJobPostingQuota(ctx, userID)
}

func (s *JobService) ReserveJobPostSlot(ctx context.Context, userID uuid.UUID) (*models.JobPostReservation, *models.JobPostingQuota, bool, error) {
	quota, err := s.computeJobPostingQuota(ctx, userID)
	if err != nil {
		return nil, nil, false, err
	}
	if quota.Remaining <= 0 {
		s.trackJobReservationMetric(ctx, "quota_denied")
		return nil, quota, false, nil
	}

	reservationID := uuid.NewString()
	now := time.Now().UTC()
	expiresAt := now.Add(s.cfg.Job.JobPostReservationTTL)
	reservationKey := s.jobReservationKey(reservationID)
	userSetKey := s.jobReservationUserSetKey(userID)

	if ok, setErr := s.redisClient.SetNX(ctx, reservationKey, userID.String(), s.cfg.Job.JobPostReservationTTL).Result(); setErr != nil {
		return nil, nil, false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("reserve slot: %v", setErr))
	} else if !ok {
		return nil, nil, false, errutil.WrapError(errutil.ErrInternal, "reserve slot id collision")
	}

	pipe := s.redisClient.TxPipeline()
	pipe.SAdd(ctx, userSetKey, reservationID)
	pipe.Expire(ctx, userSetKey, 48*time.Hour)
	if _, pipeErr := pipe.Exec(ctx); pipeErr != nil {
		// Best effort cleanup to avoid leaked reservation if set membership write fails.
		s.redisClient.Del(ctx, reservationKey)
		return nil, nil, false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("reserve slot write set: %v", pipeErr))
	}

	quota.ActiveReservations++
	quota.Remaining = maxInt(0, quota.DailyLimit-quota.UsedToday-quota.ActiveReservations)
	s.trackJobReservationMetric(ctx, "created")
	log.Printf("[JobReservation] created reservation=%s user=%s expires_at=%d", reservationID, userID, expiresAt.Unix())

	return &models.JobPostReservation{
		ID:        reservationID,
		UserID:    userID.String(),
		ExpiresAt: expiresAt,
	}, quota, true, nil
}

func (s *JobService) ReleaseJobPostSlot(ctx context.Context, userID uuid.UUID, reservationID string) (bool, error) {
	if reservationID == "" {
		return false, errutil.ErrInvalidInput
	}
	ownerID, err := s.redisClient.Get(ctx, s.jobReservationKey(reservationID)).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("release slot read: %v", err))
	}
	if ownerID != userID.String() {
		return false, errutil.ErrForbidden
	}

	pipe := s.redisClient.TxPipeline()
	pipe.Del(ctx, s.jobReservationKey(reservationID))
	pipe.SRem(ctx, s.jobReservationUserSetKey(userID), reservationID)
	if _, execErr := pipe.Exec(ctx); execErr != nil {
		return false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("release slot write: %v", execErr))
	}
	s.trackJobReservationMetric(ctx, "released")
	log.Printf("[JobReservation] released reservation=%s user=%s", reservationID, userID)
	return true, nil
}

func (s *JobService) ValidateJobPostReservation(ctx context.Context, reservationID string) (*models.JobPostReservation, bool, error) {
	if reservationID == "" {
		return nil, false, nil
	}

	userID, err := s.redisClient.Get(ctx, s.jobReservationKey(reservationID)).Result()
	if err == redis.Nil {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("validate reservation read: %v", err))
	}

	ttl, ttlErr := s.redisClient.TTL(ctx, s.jobReservationKey(reservationID)).Result()
	if ttlErr != nil {
		return nil, false, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("validate reservation ttl: %v", ttlErr))
	}
	if ttl <= 0 {
		return nil, false, nil
	}

	return &models.JobPostReservation{
		ID:        reservationID,
		UserID:    userID,
		ExpiresAt: time.Now().UTC().Add(ttl),
	}, true, nil
}

func (s *JobService) consumeJobPostReservation(ctx context.Context, userID uuid.UUID, reservationID string) error {
	if reservationID == "" {
		return nil
	}
	reservationKey := s.jobReservationKey(reservationID)
	consumedKey := s.jobReservationConsumedKey(reservationID)
	userSetKey := s.jobReservationUserSetKey(userID)

	script := redis.NewScript(`
local reservation_key = KEYS[1]
local consumed_key = KEYS[2]
local user_set_key = KEYS[3]
local expected_user = ARGV[1]
local reservation_id = ARGV[2]
local consumed_ttl_seconds = tonumber(ARGV[3])

local owner = redis.call("GET", reservation_key)
if not owner then
  return {0, ""}
end
if owner ~= expected_user then
  return {2, owner}
end
local consumed_set = redis.call("SET", consumed_key, owner, "NX", "EX", consumed_ttl_seconds)
if not consumed_set then
  return {3, owner}
end
redis.call("DEL", reservation_key)
redis.call("SREM", user_set_key, reservation_id)
return {1, owner}
`)

	result, err := script.Run(ctx, s.redisClient, []string{reservationKey, consumedKey, userSetKey}, userID.String(), reservationID, strconv.FormatInt(int64(reservationConsumedTTL/time.Second), 10)).Result()
	if err != nil {
		return errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("consume reservation script: %v", err))
	}

	values, ok := result.([]interface{})
	if !ok || len(values) == 0 {
		return errutil.WrapError(errutil.ErrInternal, "consume reservation unexpected result")
	}

	var status int64
	switch v := values[0].(type) {
	case int64:
		status = v
	case int:
		status = int64(v)
	default:
		return errutil.WrapError(errutil.ErrInternal, "consume reservation invalid status type")
	}
	switch status {
	case 1:
		s.trackJobReservationMetric(ctx, "consumed")
		log.Printf("[JobReservation] consumed reservation=%s user=%s", reservationID, userID)
		return nil
	case 0:
		s.trackJobReservationMetric(ctx, "consume_invalid")
		return errutil.ErrInvalidReservation
	case 2:
		s.trackJobReservationMetric(ctx, "consume_forbidden")
		return errutil.ErrForbidden
	case 3:
		s.trackJobReservationMetric(ctx, "consume_duplicate")
		return errutil.ErrInvalidReservation
	default:
		return errutil.WrapError(errutil.ErrInternal, "consume reservation unknown status")
	}
}

func (s *JobService) restoreJobPostReservation(ctx context.Context, userID uuid.UUID, reservationID string) {
	if reservationID == "" || s.redisClient == nil {
		return
	}
	reservationKey := s.jobReservationKey(reservationID)
	consumedKey := s.jobReservationConsumedKey(reservationID)
	userSetKey := s.jobReservationUserSetKey(userID)

	pipe := s.redisClient.TxPipeline()
	pipe.Set(ctx, reservationKey, userID.String(), s.cfg.Job.JobPostReservationTTL)
	pipe.SAdd(ctx, userSetKey, reservationID)
	pipe.Del(ctx, consumedKey)
	if _, err := pipe.Exec(ctx); err != nil {
		log.Printf("[JobReservation] restore failed reservation=%s user=%s err=%v", reservationID, userID, err)
		return
	}
	log.Printf("[JobReservation] restored reservation=%s user=%s after create rollback", reservationID, userID)
}

func (s *JobService) computeJobPostingQuota(ctx context.Context, userID uuid.UUID) (*models.JobPostingQuota, error) {
	todayUTC := time.Now().UTC().Truncate(24 * time.Hour)
	postedToday, err := s.jobRepo.CountPostedByPosterSince(ctx, userID, todayUTC)
	if err != nil {
		return nil, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count jobs posted today: %v", err))
	}
	activeReservations, cleanupErr := s.countActiveReservations(ctx, userID)
	if cleanupErr != nil {
		return nil, cleanupErr
	}

	usedToday := int(postedToday)
	remaining := maxInt(0, s.cfg.Job.MaxJobsPerDay-usedToday-activeReservations)
	return &models.JobPostingQuota{
		DailyLimit:         s.cfg.Job.MaxJobsPerDay,
		UsedToday:          usedToday,
		ActiveReservations: activeReservations,
		Remaining:          remaining,
		ResetsAt:           todayUTC.Add(24 * time.Hour),
	}, nil
}

func (s *JobService) countActiveReservations(ctx context.Context, userID uuid.UUID) (int, error) {
	setKey := s.jobReservationUserSetKey(userID)
	ids, err := s.redisClient.SMembers(ctx, setKey).Result()
	if err != nil {
		return 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("list active reservations: %v", err))
	}
	if len(ids) == 0 {
		return 0, nil
	}

	pipe := s.redisClient.Pipeline()
	existsCmds := make([]*redis.IntCmd, 0, len(ids))
	for _, reservationID := range ids {
		existsCmds = append(existsCmds, pipe.Exists(ctx, s.jobReservationKey(reservationID)))
	}
	if _, execErr := pipe.Exec(ctx); execErr != nil {
		return 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count active reservations: %v", execErr))
	}

	activeCount := 0
	staleIDs := make([]interface{}, 0)
	for i, cmd := range existsCmds {
		exists, cmdErr := cmd.Result()
		if cmdErr != nil {
			return 0, errutil.WrapError(errutil.ErrInternal, fmt.Sprintf("count active reservation entry: %v", cmdErr))
		}
		if exists > 0 {
			activeCount++
		} else {
			staleIDs = append(staleIDs, ids[i])
		}
	}

	if len(staleIDs) > 0 {
		s.redisClient.SRem(ctx, setKey, staleIDs...)
	}

	return activeCount, nil
}

func (s *JobService) jobReservationKey(reservationID string) string {
	return fmt.Sprintf("%s:job_post_reservation:%s", s.cfg.Redis.KeyPrefix, reservationID)
}

func (s *JobService) jobReservationConsumedKey(reservationID string) string {
	return fmt.Sprintf("%s:job_post_reservation_consumed:%s", s.cfg.Redis.KeyPrefix, reservationID)
}

func (s *JobService) jobReservationUserSetKey(userID uuid.UUID) string {
	return fmt.Sprintf("%s:job_post_reservation_user:%s", s.cfg.Redis.KeyPrefix, userID.String())
}

func (s *JobService) trackJobReservationMetric(ctx context.Context, metric string) {
	key := fmt.Sprintf("%s:metrics:job_post_reservation:%s:%s", s.cfg.Redis.KeyPrefix, metric, time.Now().UTC().Format("2006-01-02"))
	pipe := s.redisClient.TxPipeline()
	pipe.Incr(ctx, key)
	pipe.Expire(ctx, key, 14*24*time.Hour)
	_, _ = pipe.Exec(ctx)
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
