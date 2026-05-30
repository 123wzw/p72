package models

import "time"

type TaskStatus string

const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusQueued    TaskStatus = "queued"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusCompleted TaskStatus = "completed"
	TaskStatusFailed    TaskStatus = "failed"
)

type ObservationTask struct {
	TaskID       string     `json:"task_id"`
	TelescopeID  string     `json:"telescope_id"`
	SourceName   string     `json:"source_name"`
	ObsTime      time.Time  `json:"observation_time"`
	FrequencyMHz float64    `json:"frequency_mhz"`
	BandwidthMHz float64    `json:"bandwidth_mhz"`
	NumChannels  int        `json:"num_channels"`
	SamplingTime float64    `json:"sampling_time_ms"`
	DurationSec  float64    `json:"duration_sec"`
	Status       TaskStatus `json:"status"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	ErrorMsg     string     `json:"error_message,omitempty"`
}

type SubmitTaskRequest struct {
	TelescopeID  string    `json:"telescope_id" binding:"required"`
	SourceName   string    `json:"source_name" binding:"required"`
	ObsTime      time.Time `json:"observation_time" binding:"required"`
	FrequencyMHz float64   `json:"frequency_mhz" binding:"required,gt=0"`
	BandwidthMHz float64   `json:"bandwidth_mhz" binding:"required,gt=0"`
	NumChannels  int       `json:"num_channels" binding:"required,gt=0"`
	SamplingTime float64   `json:"sampling_time_ms" binding:"required,gt=0"`
	DurationSec  float64   `json:"duration_sec" binding:"required,gt=0"`
}

type TaskProgressResponse struct {
	TaskID      string     `json:"task_id"`
	Status      TaskStatus `json:"status"`
	Progress    float64    `json:"progress"`
	Message     string     `json:"message,omitempty"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

type PulsarCandidate struct {
	TaskID        string    `json:"task_id"`
	TelescopeID   string    `json:"telescope_id"`
	SourceName    string    `json:"source_name"`
	Period        float64   `json:"period_ms"`
	DM            float64   `json:"dm_pccm3"`
	SNR           float64   `json:"snr"`
	Width         float64   `json:"width_ms"`
	Chisq         float64   `json:"chisq"`
	DetectionTime time.Time `json:"detection_time"`
}

type TaskResult struct {
	TaskID              string                   `json:"task_id"`
	Status              TaskStatus               `json:"status"`
	Candidates          []PulsarCandidate        `json:"candidates,omitempty"`
	MatchedCandidates   []map[string]interface{} `json:"matched_candidates,omitempty"`
	CatalogMatch        map[string]interface{}   `json:"catalog_match,omitempty"`
	GridDataKey         string                   `json:"grid_data_key,omitempty"`
	DMPeriodPlot        []byte                   `json:"dm_period_plot,omitempty"`
	Features            map[string]float64       `json:"features,omitempty"`
	ErrorMsg            string                   `json:"error_message,omitempty"`
	CompletedAt         time.Time                `json:"completed_at,omitempty"`
}

type KafkaTaskMessage struct {
	TaskID       string    `json:"task_id"`
	TelescopeID  string    `json:"telescope_id"`
	SourceName   string    `json:"source_name"`
	ObsTime      time.Time `json:"observation_time"`
	FrequencyMHz float64   `json:"frequency_mhz"`
	BandwidthMHz float64   `json:"bandwidth_mhz"`
	NumChannels  int       `json:"num_channels"`
	SamplingTime float64   `json:"sampling_time_ms"`
	DurationSec  float64   `json:"duration_sec"`
	FITSFileKey  string    `json:"fits_file_key"`
	Simulated    bool      `json:"simulated"`
}
