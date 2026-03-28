package service

import (
	"context"
	"fmt"
	"strings"

	gigv1 "git.xsenth.com/neosenth/vihi-gen-go/gig/v1"
	"git.xsenth.com/neosenth/vihi-gig-service/internal/models"
	"git.xsenth.com/neosenth/vihi-gig-service/pkg/errutil"
	"github.com/google/uuid"
)

type workflowNotificationContext struct {
	workflow *models.GigWorkflowInstance
	gig      *models.Gig
	quote    *models.Quote
}

func (s *GigService) BatchGetWorkflowNotificationViews(
	ctx context.Context,
	refs []*gigv1.WorkflowNotificationRef,
) ([]*gigv1.WorkflowNotificationView, error) {
	if len(refs) == 0 {
		return nil, nil
	}

	views := make([]*gigv1.WorkflowNotificationView, 0, len(refs))
	for _, ref := range refs {
		if ref == nil {
			continue
		}
		view, err := s.buildWorkflowNotificationView(ctx, ref)
		if err != nil {
			return nil, err
		}
		if view != nil {
			views = append(views, view)
		}
	}
	return views, nil
}

func (s *GigService) buildWorkflowNotificationView(
	ctx context.Context,
	ref *gigv1.WorkflowNotificationRef,
) (*gigv1.WorkflowNotificationView, error) {
	viewerID, err := uuid.Parse(strings.TrimSpace(ref.GetViewerId()))
	if err != nil || viewerID == uuid.Nil {
		return nil, nil
	}

	contextRow, err := s.resolveWorkflowNotificationContext(ctx, ref)
	if err != nil {
		return nil, err
	}
	if contextRow == nil || contextRow.gig == nil || contextRow.quote == nil {
		return nil, nil
	}

	if contextRow.workflow != nil {
		if viewerID != contextRow.workflow.PosterID && viewerID != contextRow.workflow.WorkerID {
			return nil, nil
		}
		return s.buildWorkflowNotificationViewFromWorkflow(ctx, ref, viewerID, contextRow), nil
	}

	if viewerID != contextRow.gig.PosterID && viewerID != contextRow.quote.QuoterID {
		return nil, nil
	}
	return s.buildWorkflowNotificationViewFromQuote(ref, viewerID, contextRow), nil
}

func (s *GigService) resolveWorkflowNotificationContext(
	ctx context.Context,
	ref *gigv1.WorkflowNotificationRef,
) (*workflowNotificationContext, error) {
	var (
		workflow *models.GigWorkflowInstance
		gig      *models.Gig
		quote    *models.Quote
		err      error
	)

	if workflowID, parseErr := uuid.Parse(strings.TrimSpace(ref.GetWorkflowInstanceId())); parseErr == nil && workflowID != uuid.Nil {
		workflow, gig, quote, _, err = s.loadWorkflowContext(ctx, workflowID)
		if err != nil {
			if err == errutil.ErrNotFound {
				workflow = nil
			} else {
				return nil, fmt.Errorf("load workflow notification context %s: %w", workflowID, err)
			}
		}
	}

	if quote == nil {
		if quoteID, parseErr := uuid.Parse(strings.TrimSpace(ref.GetQuoteId())); parseErr == nil && quoteID != uuid.Nil {
			quote, err = s.quoteRepo.GetByID(ctx, quoteID)
			if err != nil {
				if err == errutil.ErrNotFound {
					quote = nil
				} else {
					return nil, fmt.Errorf("get quote for notification %s: %w", quoteID, err)
				}
			}
			if workflow == nil && quote != nil {
				workflow, err = s.workflowRepo.GetLatestByQuoteID(ctx, quoteID)
				if err != nil {
					return nil, fmt.Errorf("get latest workflow by quote id %s: %w", quoteID, err)
				}
			}
		}
	}

	if gig == nil && quote != nil {
		gig, err = s.gigRepo.GetByID(ctx, quote.GigID)
		if err != nil {
			if err == errutil.ErrNotFound {
				gig = nil
			} else {
				return nil, fmt.Errorf("get gig for notification quote %s: %w", quote.ID, err)
			}
		}
	}

	if gig == nil {
		if gigID, parseErr := uuid.Parse(strings.TrimSpace(ref.GetGigId())); parseErr == nil && gigID != uuid.Nil {
			gig, err = s.gigRepo.GetByID(ctx, gigID)
			if err != nil {
				if err == errutil.ErrNotFound {
					gig = nil
				} else {
					return nil, fmt.Errorf("get gig for notification %s: %w", gigID, err)
				}
			}
			if workflow == nil && gig != nil {
				workflow, err = s.workflowRepo.GetLatestByGigID(ctx, gigID)
				if err != nil {
					return nil, fmt.Errorf("get latest workflow by gig id %s: %w", gigID, err)
				}
			}
			if quote == nil && workflow != nil {
				quote, err = s.quoteRepo.GetByID(ctx, workflow.QuoteID)
				if err != nil && err != errutil.ErrNotFound {
					return nil, fmt.Errorf("get workflow quote %s: %w", workflow.QuoteID, err)
				}
				if err == errutil.ErrNotFound {
					quote = nil
				}
			}
		}
	}

	if quote == nil && workflow != nil {
		quote, err = s.quoteRepo.GetByID(ctx, workflow.QuoteID)
		if err != nil {
			if err == errutil.ErrNotFound {
				quote = nil
			} else {
				return nil, fmt.Errorf("get quote for workflow %s: %w", workflow.ID, err)
			}
		}
	}

	if gig == nil && workflow != nil {
		gig, err = s.gigRepo.GetByID(ctx, workflow.GigID)
		if err != nil {
			if err == errutil.ErrNotFound {
				gig = nil
			} else {
				return nil, fmt.Errorf("get gig for workflow %s: %w", workflow.ID, err)
			}
		}
	}

	if gig == nil || quote == nil {
		return nil, nil
	}

	return &workflowNotificationContext{
		workflow: workflow,
		gig:      gig,
		quote:    quote,
	}, nil
}

func (s *GigService) buildWorkflowNotificationViewFromWorkflow(
	ctx context.Context,
	ref *gigv1.WorkflowNotificationRef,
	viewerID uuid.UUID,
	contextRow *workflowNotificationContext,
) *gigv1.WorkflowNotificationView {
	card := s.buildWorkflowCardForViewer(ctx, contextRow.workflow, contextRow.gig, contextRow.quote, viewerID)
	if card == nil {
		return nil
	}

	resolvedRef := &gigv1.WorkflowNotificationRef{
		WorkflowInstanceId: contextRow.workflow.ID.String(),
		ViewerId:           viewerID.String(),
		QuoteId:            contextRow.quote.ID.String(),
		GigId:              contextRow.gig.ID.String(),
	}

	view := &gigv1.WorkflowNotificationView{
		Ref:            resolvedRef,
		ConversationId: contextRow.workflow.ConversationID.String(),
		State:          workflowNotificationStateFromWorkflow(contextRow.workflow.State),
		Title:          strings.TrimSpace(card.GetTitle()),
		Body:           strings.TrimSpace(card.GetBody()),
		GigTitle:       firstNonEmpty(strings.TrimSpace(card.GetGigTitle()), contextRow.gig.Title),
		Price:          card.GetPrice(),
		Currency:       firstNonEmpty(strings.TrimSpace(card.GetCurrency()), contextRow.quote.Currency, contextRow.gig.Currency),
		MediaUrl:       strings.TrimSpace(card.GetMediaUrl()),
		Actions:        workflowNotificationActionsFromCard(card, contextRow.workflow.ConversationID.String(), contextRow.gig.ID.String()),
		IsTerminal:     card.GetIsTerminal(),
		ContentId:      strings.TrimSpace(card.GetContentId()),
	}
	if view.Title == "" {
		view.Title = workflowNotificationTitleFallback(contextRow.workflow.State)
	}
	if view.Body == "" {
		view.Body = workflowNotificationBodyFallback(contextRow.workflow.State)
	}
	if view.Price == 0 {
		view.Price = contextRow.quote.Amount
	}
	return view
}

func (s *GigService) buildWorkflowNotificationViewFromQuote(
	ref *gigv1.WorkflowNotificationRef,
	viewerID uuid.UUID,
	contextRow *workflowNotificationContext,
) *gigv1.WorkflowNotificationView {
	quote := contextRow.quote
	gig := contextRow.gig
	if quote == nil || gig == nil {
		return nil
	}

	isPoster := viewerID == gig.PosterID
	isQuoter := viewerID == quote.QuoterID
	if !isPoster && !isQuoter {
		return nil
	}

	view := &gigv1.WorkflowNotificationView{
		Ref: &gigv1.WorkflowNotificationRef{
			ViewerId: viewerID.String(),
			QuoteId:  quote.ID.String(),
			GigId:    gig.ID.String(),
		},
		GigTitle:  gig.Title,
		Price:     quote.Amount,
		Currency:  firstNonEmpty(quote.Currency, gig.Currency),
		MediaUrl:  s.gigContentThumbnailURL(context.Background(), gig.ContentID),
		ContentId: gig.ContentID.String(),
	}
	if quote.ConversationID.Valid {
		view.ConversationId = quote.ConversationID.UUID.String()
	}

	switch quote.Status {
	case models.QuoteStatusPending:
		view.State = "pending"
		if isPoster {
			view.Title = "New quote"
			view.Body = "A quote was placed on your gig."
			view.Actions = []*gigv1.WorkflowNotificationAction{
				workflowNotificationAction("ACCEPT_QUOTE", "Accept", "primary", "", true),
				workflowNotificationAction("REJECT_QUOTE", "Reject", "destructive", "", true),
			}
			return view
		}
		return nil
	case models.QuoteStatusAccepted:
		view.State = "accepted"
		view.Title = "Quote accepted"
		view.Body = "Accepted quote is ready for chat."
		if view.ConversationId != "" {
			view.Actions = []*gigv1.WorkflowNotificationAction{
				workflowNotificationAction("OPEN_CHAT", "Chat", "primary", "vihi://chat/"+view.ConversationId, true),
			}
		} else {
			view.Actions = []*gigv1.WorkflowNotificationAction{
				workflowNotificationAction("OPEN_GIG", "View Gig", "primary", "vihi://gig/"+gig.ID.String(), true),
			}
		}
	case models.QuoteStatusRejected:
		view.State = "rejected"
		view.Title = "Quote declined"
		view.Body = "This quote was not selected."
		view.Actions = []*gigv1.WorkflowNotificationAction{
			workflowNotificationAction("OPEN_GIG", "View Gig", "secondary", "vihi://gig/"+gig.ID.String(), true),
		}
	case models.QuoteStatusWithdrawn:
		view.State = "withdrawn"
		view.Title = "Quote withdrawn"
		if isPoster {
			view.Body = "The quoter withdrew this quote."
		} else {
			view.Body = "You withdrew this quote."
		}
	case models.QuoteStatusHired:
		view.State = "hired"
		view.Title = "You're hired!"
		view.Body = "You were selected for this gig."
		if isPoster {
			view.Title = "Worker hired"
			view.Body = "You hired this quoter."
		}
		if view.ConversationId != "" {
			view.Actions = []*gigv1.WorkflowNotificationAction{
				workflowNotificationAction("OPEN_CHAT", "Chat", "primary", "vihi://chat/"+view.ConversationId, true),
			}
		}
	default:
		return nil
	}

	return view
}

func workflowNotificationActionsFromCard(
	card *gigv1.WorkflowCard,
	conversationID string,
	gigID string,
) []*gigv1.WorkflowNotificationAction {
	if card == nil {
		return nil
	}
	out := make([]*gigv1.WorkflowNotificationAction, 0, len(card.GetActions())+1)
	for _, action := range card.GetActions() {
		if action == nil {
			continue
		}
		key, deepLink := workflowNotificationActionKey(action.GetActionType(), conversationID, gigID)
		if key == "" {
			continue
		}
		out = append(out, workflowNotificationAction(
			key,
			firstNonEmpty(strings.TrimSpace(action.GetLabel()), workflowNotificationActionLabelFallback(key)),
			workflowActionStyleName(action.GetStyle()),
			deepLink,
			true,
		))
	}
	if len(out) == 0 && strings.TrimSpace(conversationID) != "" && !card.GetIsTerminal() {
		out = append(out, workflowNotificationAction("OPEN_CHAT", "Open Chat", "primary", "vihi://chat/"+conversationID, true))
	}
	return out
}

func workflowNotificationActionKey(actionType gigv1.GigWorkflowActionType, conversationID, gigID string) (string, string) {
	switch actionType {
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RATE_NOW:
		return "OPEN_RATING", "vihi://gig/" + gigID + "/rate"
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW_HAPPY_CODE:
		return "OPEN_HAPPY_CODE", "vihi://gig/" + gigID + "/happy-code"
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_VIEW,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_OPEN_GIG:
		return "OPEN_GIG", "vihi://gig/" + gigID
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_HIRE:
		return "OPEN_CHAT", workflowNotificationChatLink(conversationID, gigID)
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REJECT:
		return "OPEN_CHAT", workflowNotificationChatLink(conversationID, gigID)
	case gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_START_GIG,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REQUEST_COMPLETION,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_REGENERATE_HAPPY_CODE,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_RESEND_HAPPY_CODE,
		gigv1.GigWorkflowActionType_GIG_WORKFLOW_ACTION_TYPE_ENTER_HAPPY_CODE:
		return "OPEN_CHAT", workflowNotificationChatLink(conversationID, gigID)
	default:
		return "", ""
	}
}

func workflowNotificationActionLabelFallback(key string) string {
	switch key {
	case "OPEN_CHAT":
		return "Open Chat"
	case "OPEN_GIG":
		return "View Gig"
	case "OPEN_RATING":
		return "Rate Now"
	case "OPEN_HAPPY_CODE":
		return "View Code"
	default:
		return "Open"
	}
}

func workflowNotificationChatLink(conversationID, gigID string) string {
	if strings.TrimSpace(conversationID) != "" {
		return "vihi://chat/" + conversationID
	}
	if strings.TrimSpace(gigID) != "" {
		return "vihi://gig/" + gigID
	}
	return ""
}

func workflowNotificationAction(
	key string,
	label string,
	style string,
	deepLink string,
	enabled bool,
) *gigv1.WorkflowNotificationAction {
	return &gigv1.WorkflowNotificationAction{
		Key:      key,
		Label:    label,
		Style:    style,
		DeepLink: deepLink,
		Enabled:  enabled,
	}
}

func workflowNotificationStateFromWorkflow(state string) string {
	switch state {
	case models.WorkflowStateAwaitingHire,
		models.WorkflowStateAwaitingWorkerStart,
		models.WorkflowStateAwaitingStartApproval,
		models.WorkflowStateInProgress,
		models.WorkflowStateCompletionRequested,
		models.WorkflowStateHappyCodeIssued:
		return "pending"
	case models.WorkflowStateCompleted:
		return "completed"
	case models.WorkflowStateCancelledByPoster,
		models.WorkflowStateCancelledByWorker:
		return "cancelled"
	case models.WorkflowStateSuperseded:
		return "rejected"
	default:
		return "info"
	}
}

func workflowNotificationTitleFallback(state string) string {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return "Quote accepted"
	case models.WorkflowStateAwaitingWorkerStart:
		return "Worker hired"
	case models.WorkflowStateAwaitingStartApproval:
		return "Start requested"
	case models.WorkflowStateInProgress:
		return "Gig in progress"
	case models.WorkflowStateCompletionRequested, models.WorkflowStateHappyCodeIssued:
		return "Completion requested"
	case models.WorkflowStateCompleted:
		return "Gig completed"
	case models.WorkflowStateCancelledByPoster, models.WorkflowStateCancelledByWorker:
		return "Gig cancelled"
	default:
		return "Gig update"
	}
}

func workflowNotificationBodyFallback(state string) string {
	switch state {
	case models.WorkflowStateAwaitingHire:
		return "Accepted quote is ready for chat."
	case models.WorkflowStateAwaitingWorkerStart:
		return "The worker was hired and can start soon."
	case models.WorkflowStateAwaitingStartApproval:
		return "Start was requested and is waiting for approval."
	case models.WorkflowStateInProgress:
		return "This gig is in progress."
	case models.WorkflowStateCompletionRequested, models.WorkflowStateHappyCodeIssued:
		return "Completion is waiting on the happy code flow."
	case models.WorkflowStateCompleted:
		return "The gig has been completed."
	case models.WorkflowStateCancelledByPoster, models.WorkflowStateCancelledByWorker:
		return "The gig was cancelled."
	default:
		return "There is a new gig update."
	}
}

func workflowActionStyleName(style gigv1.WorkflowActionStyle) string {
	switch style {
	case gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_PRIMARY:
		return "primary"
	case gigv1.WorkflowActionStyle_WORKFLOW_ACTION_STYLE_DESTRUCTIVE:
		return "destructive"
	default:
		return "secondary"
	}
}
