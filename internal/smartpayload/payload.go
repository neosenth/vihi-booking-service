package smartpayload

import "encoding/json"

const (
	SchemaVersion = "smart_message_payload_v1"

	StatePending    = "pending"
	StateCompleted  = "completed"
	StateDenied     = "denied"
	StateExpired    = "expired"
	StateSuperseded = "superseded"
	StateInfo       = "info"

	ActionStylePrimary     = "primary"
	ActionStyleSecondary   = "secondary"
	ActionStyleDestructive = "destructive"

	ActionOpenChat                     = "OPEN_CHAT"
	ActionOpenJob                      = "OPEN_JOB"
	ActionOpenRatingDetail             = "OPEN_RATING_DETAIL"
	ActionOpenRatingSheet              = "OPEN_RATING_SHEET"
	ActionOpenCompleteJobWithCodeSheet = "OPEN_COMPLETE_JOB_WITH_CODE_SHEET"
	ActionAcknowledgeHire              = "ACKNOWLEDGE_HIRE"
	ActionIssueHappyCode               = "ISSUE_HAPPY_CODE"
	ActionFetchHappyCodeForPoster      = "FETCH_HAPPY_CODE_FOR_POSTER"
	ActionRegenerateHappyCode          = "REGENERATE_HAPPY_CODE"
	ActionResendHappyCodePush          = "RESEND_HAPPY_CODE_PUSH"
)

type Action struct {
	Key   string `json:"key"`
	Label string `json:"label"`
	Style string `json:"style,omitempty"`
}

type Attribute struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

type Payload struct {
	SchemaVersion    string            `json:"schema_version"`
	UiTemplateID     string            `json:"ui_template_id"`
	Title            string            `json:"title,omitempty"`
	Body             string            `json:"body,omitempty"`
	InteractionState string            `json:"interaction_state,omitempty"`
	ClientActions    []Action          `json:"client_actions,omitempty"`
	DataHooks        map[string]string `json:"data_hooks,omitempty"`
	Attributes       []Attribute       `json:"attributes,omitempty"`
}

func (p Payload) Marshal() ([]byte, error) {
	if p.SchemaVersion == "" {
		p.SchemaVersion = SchemaVersion
	}
	return json.Marshal(p)
}

func MustMarshal(p Payload) []byte {
	out, err := p.Marshal()
	if err != nil {
		panic(err)
	}
	return out
}

func MergePatchForState(state string, actions []Action) []byte {
	patch := map[string]interface{}{
		"interaction_state": state,
		"client_actions":    actions,
	}
	out, err := json.Marshal(patch)
	if err != nil {
		panic(err)
	}
	return out
}
