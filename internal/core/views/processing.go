package views

import (
	"encoding/json"
	"time"
)

// ProcessingStatus separates attempts from durable evidence. An unknown
// result is deliberately not inferred from a successful job alone.
type ProcessingStatus struct {
	AssetID string `json:"asset_id"`
	Revision int `json:"asset_revision"`
	Generation int64 `json:"generation"`
	StorageState string `json:"storage_state"`
	Busy bool `json:"busy"`
	BlockedReason string `json:"blocked_reason,omitempty"`
	HasSnapshot bool `json:"-"`
	NativeSource bool `json:"native_source,omitempty"`
	CoreProfileApply bool `json:"core_profile_apply,omitempty"`
	CoreProfileTargets []string `json:"core_profile_targets,omitempty"`
	CoreProfileReason string `json:"core_profile_reason,omitempty"`
	Stages []ProcessingStage `json:"stages"`
}

type ProcessingStage struct {
	Capability string `json:"capability"`
	Latest *ProcessingExecution `json:"latest_execution"`
	ResultState string `json:"result_state"`
	ResultProfile string `json:"result_profile_id,omitempty"`
	Reprocess ProcessingAction `json:"reprocess"`
	Retry ProcessingAction `json:"retry"`
}

type ProcessingExecution struct {
	JobID string `json:"job_id"`
	StepID string `json:"step_id"`
	Name string `json:"name"`
	State string `json:"state"`
	JobState string `json:"job_state"`
	ProfileID string `json:"profile_id,omitempty"`
	Attempt int `json:"attempt"`
	MaxAttempts int `json:"max_attempts"`
	ErrorCode string `json:"error_code,omitempty"`
	ErrorMessage string `json:"error_message,omitempty"`
	UpdatedAt time.Time `json:"updated_at"`
	DueAt *time.Time `json:"due_at,omitempty"`
	Plan json.RawMessage `json:"-"`
	RetryCount int `json:"-"`
	Canceled bool `json:"-"`
}

type ProcessingAction struct {
	Supported bool `json:"supported"`
	Allowed bool `json:"allowed"`
	Reason string `json:"reason,omitempty"`
	AffectedSteps []string `json:"affected_steps,omitempty"`
}
