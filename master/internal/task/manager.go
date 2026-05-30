package task

import (
	"context"
	"encoding/json"
	"fmt"
	"pulsar-master/internal/config"
	"pulsar-master/internal/influxdb"
	"pulsar-master/internal/kafka"
	"pulsar-master/internal/minio"
	"pulsar-master/internal/models"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Manager struct {
	cfg        *config.Config
	kafkaProd  *kafka.Producer
	minioCli   *minio.Client
	influxCli  *influxdb.Client
	logger     *zap.Logger
	tasks      map[string]*models.ObservationTask
	tasksMutex sync.RWMutex
}

func NewManager(cfg *config.Config, kafkaProd *kafka.Producer, minioCli *minio.Client, influxCli *influxdb.Client, logger *zap.Logger) *Manager {
	return &Manager{
		cfg:       cfg,
		kafkaProd: kafkaProd,
		minioCli:  minioCli,
		influxCli: influxCli,
		logger:    logger,
		tasks:     make(map[string]*models.ObservationTask),
	}
}

func (m *Manager) SubmitTask(ctx context.Context, req *models.SubmitTaskRequest) (*models.ObservationTask, error) {
	taskID := uuid.New().String()
	now := time.Now()

	task := &models.ObservationTask{
		TaskID:       taskID,
		TelescopeID:  req.TelescopeID,
		SourceName:   req.SourceName,
		ObsTime:      req.ObsTime,
		FrequencyMHz: req.FrequencyMHz,
		BandwidthMHz: req.BandwidthMHz,
		NumChannels:  req.NumChannels,
		SamplingTime: req.SamplingTime,
		DurationSec:  req.DurationSec,
		Status:       models.TaskStatusPending,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	m.tasksMutex.Lock()
	m.tasks[taskID] = task
	m.tasksMutex.Unlock()

	fitsFileKey := fmt.Sprintf("raw/%s/%s.fits", req.TelescopeID, taskID)
	fitsHeader := m.generateSimulatedFITSHeader(task)
	if err := m.minioCli.UploadFITS(ctx, fitsFileKey, fitsHeader); err != nil {
		m.updateTaskStatus(taskID, models.TaskStatusFailed, err.Error())
		return nil, fmt.Errorf("failed to store FITS header: %w", err)
	}

	go m.publishWithRetry(taskID, req, fitsFileKey, true)

	return task, nil
}

func (m *Manager) SubmitTaskWithFITS(ctx context.Context, req *models.SubmitTaskRequest, fitsData []byte) (*models.ObservationTask, error) {
	taskID := uuid.New().String()
	now := time.Now()

	task := &models.ObservationTask{
		TaskID:       taskID,
		TelescopeID:  req.TelescopeID,
		SourceName:   req.SourceName,
		ObsTime:      req.ObsTime,
		FrequencyMHz: req.FrequencyMHz,
		BandwidthMHz: req.BandwidthMHz,
		NumChannels:  req.NumChannels,
		SamplingTime: req.SamplingTime,
		DurationSec:  req.DurationSec,
		Status:       models.TaskStatusPending,
		CreatedAt:    now,
		UpdatedAt:    now,
	}

	m.tasksMutex.Lock()
	m.tasks[taskID] = task
	m.tasksMutex.Unlock()

	fitsFileKey := fmt.Sprintf("raw/%s/%s.fits", req.TelescopeID, taskID)
	if err := m.minioCli.UploadFITS(ctx, fitsFileKey, fitsData); err != nil {
		m.updateTaskStatus(taskID, models.TaskStatusFailed, err.Error())
		return nil, fmt.Errorf("failed to store FITS data: %w", err)
	}

	go m.publishWithRetry(taskID, req, fitsFileKey, false)

	return task, nil
}

func (m *Manager) publishWithRetry(taskID string, req *models.SubmitTaskRequest, fitsFileKey string, simulated bool) {
	maxRetries := 5
	backoff := time.Second

	kafkaMsg := &models.KafkaTaskMessage{
		TaskID:       taskID,
		TelescopeID:  req.TelescopeID,
		SourceName:   req.SourceName,
		ObsTime:      req.ObsTime,
		FrequencyMHz: req.FrequencyMHz,
		BandwidthMHz: req.BandwidthMHz,
		NumChannels:  req.NumChannels,
		SamplingTime: req.SamplingTime,
		DurationSec:  req.DurationSec,
		FITSFileKey:  fitsFileKey,
		Simulated:    simulated,
	}

	for i := 0; i < maxRetries; i++ {
		if err := m.kafkaProd.PublishTask(kafkaMsg); err != nil {
			m.logger.Warn("Failed to publish task, retrying",
				zap.String("task_id", taskID),
				zap.Int("attempt", i+1),
				zap.Error(err),
			)
			time.Sleep(backoff)
			backoff *= 2
			continue
		}

		m.updateTaskStatus(taskID, models.TaskStatusQueued, "Task published to Kafka")
		_ = m.influxCli.WriteTaskProgress(context.Background(), taskID, models.TaskStatusQueued, 0.0, "Task queued for processing")
		m.logger.Info("Task published successfully", zap.String("task_id", taskID))
		return
	}

	m.updateTaskStatus(taskID, models.TaskStatusFailed, "Failed to publish task after max retries")
	m.logger.Error("Failed to publish task after max retries", zap.String("task_id", taskID))
}

func (m *Manager) GetTask(taskID string) (*models.ObservationTask, bool) {
	m.tasksMutex.RLock()
	defer m.tasksMutex.RUnlock()
	task, exists := m.tasks[taskID]
	return task, exists
}

func (m *Manager) ListTasks(telescopeID string) []*models.ObservationTask {
	m.tasksMutex.RLock()
	defer m.tasksMutex.RUnlock()

	var tasks []*models.ObservationTask
	for _, task := range m.tasks {
		if telescopeID == "" || task.TelescopeID == telescopeID {
			tasks = append(tasks, task)
		}
	}
	return tasks
}

func (m *Manager) GetTaskProgress(ctx context.Context, taskID string) (*models.TaskProgressResponse, error) {
	m.tasksMutex.RLock()
	task, exists := m.tasks[taskID]
	m.tasksMutex.RUnlock()

	if !exists {
		return nil, fmt.Errorf("task not found: %s", taskID)
	}

	progress, err := m.influxCli.QueryTaskProgress(ctx, taskID)
	if err != nil || progress == nil {
		return &models.TaskProgressResponse{
			TaskID:    taskID,
			Status:    task.Status,
			Progress:  getProgressForStatus(task.Status),
			Message:   task.ErrorMsg,
			UpdatedAt: task.UpdatedAt,
		}, nil
	}

	return progress, nil
}

func (m *Manager) GetTaskResult(ctx context.Context, taskID string) (*models.TaskResult, error) {
	resultKey := fmt.Sprintf("results/%s/result.json", taskID)
	data, err := m.minioCli.DownloadResult(ctx, resultKey)
	if err != nil {
		return nil, fmt.Errorf("result not found: %w", err)
	}

	var result models.TaskResult
	if err := json.Unmarshal(data, &result); err != nil {
		return nil, fmt.Errorf("failed to parse result: %w", err)
	}

	return &result, nil
}

func (m *Manager) GetDownloadURL(ctx context.Context, taskID string, fileType string) (string, error) {
	var objectKey string
	switch fileType {
	case "fits":
		m.tasksMutex.RLock()
		task, exists := m.tasks[taskID]
		m.tasksMutex.RUnlock()
		if !exists {
			return "", fmt.Errorf("task not found")
		}
		objectKey = fmt.Sprintf("raw/%s/%s.fits", task.TelescopeID, taskID)
	case "result":
		objectKey = fmt.Sprintf("results/%s/result.json", taskID)
	case "plot":
		objectKey = fmt.Sprintf("results/%s/dm_period_plot.png", taskID)
	case "grid":
		objectKey = fmt.Sprintf("results/%s/dm_period_grid.json", taskID)
	default:
		return "", fmt.Errorf("invalid file type: %s", fileType)
	}

	return m.minioCli.GetPresignedURL(ctx, objectKey)
}

func (m *Manager) GetGridData(ctx context.Context, taskID string) (map[string]interface{}, error) {
	gridKey := fmt.Sprintf("results/%s/dm_period_grid.json", taskID)
	data, err := m.minioCli.DownloadResult(ctx, gridKey)
	if err != nil {
		return nil, fmt.Errorf("grid data not found: %w", err)
	}

	var gridData map[string]interface{}
	if err := json.Unmarshal(data, &gridData); err != nil {
		return nil, fmt.Errorf("failed to parse grid data: %w", err)
	}

	return gridData, nil
}

type RefineRequest struct {
	PeriodMin    float64 `json:"period_min"`
	PeriodMax    float64 `json:"period_max"`
	DMMin        float64 `json:"dm_min"`
	DMMax        float64 `json:"dm_max"`
	SNRThreshold float64 `json:"snr_threshold"`
}

func (m *Manager) RefineCandidates(ctx context.Context, taskID string, req *RefineRequest) (*models.TaskResult, error) {
	result, err := m.GetTaskResult(ctx, taskID)
	if err != nil {
		return nil, err
	}

	var refinedCandidates []models.PulsarCandidate
	for _, cand := range result.Candidates {
		if cand.Period < req.PeriodMin || cand.Period > req.PeriodMax {
			continue
		}
		if cand.DM < req.DMMin || cand.DM > req.DMMax {
			continue
		}
		if cand.SNR < req.SNRThreshold {
			continue
		}
		refinedCandidates = append(refinedCandidates, cand)
	}

	result.Candidates = refinedCandidates

	if result.MatchedCandidates != nil {
		var refinedMatched []map[string]interface{}
		for _, cand := range result.MatchedCandidates {
			period, _ := cand["period_ms"].(float64)
			dm, _ := cand["dm_pccm3"].(float64)
			snr, _ := cand["snr"].(float64)

			if period < req.PeriodMin || period > req.PeriodMax {
				continue
			}
			if dm < req.DMMin || dm > req.DMMax {
				continue
			}
			if snr < req.SNRThreshold {
				continue
			}
			refinedMatched = append(refinedMatched, cand)
		}
		result.MatchedCandidates = refinedMatched
	}

	return result, nil
}

func (m *Manager) updateTaskStatus(taskID string, status models.TaskStatus, errorMsg string) {
	m.tasksMutex.Lock()
	defer m.tasksMutex.Unlock()
	if task, exists := m.tasks[taskID]; exists {
		task.Status = status
		task.UpdatedAt = time.Now()
		if errorMsg != "" && status == models.TaskStatusFailed {
			task.ErrorMsg = errorMsg
		}
	}
}

func (m *Manager) generateSimulatedFITSHeader(task *models.ObservationTask) []byte {
	header := fmt.Sprintf("SIMPLE  =                    T / conforms to FITS standard\n"+
		"BITPIX  =                  -64 / number of bits per data pixel\n"+
		"NAXIS   =                    2 / number of data axes\n"+
		"NAXIS1  =             %8d / number of channels\n"+
		"NAXIS2  =             %8d / number of time samples\n"+
		"TELESCOP= '%-16s'/ telescope name\n"+
		"SOURCE  = '%-16s'/ source name\n"+
		"OBS_TIME= %-16.3f / observation time (MJD)\n"+
		"FREQ    =             %8.2f / center frequency (MHz)\n"+
		"BW      =             %8.2f / bandwidth (MHz)\n"+
		"TSAMP   =         %12.6e / sampling time (s)\n"+
		"DURATION=             %8.2f / observation duration (s)\n"+
		"SIM_MODE=                    T / simulated data mode\n"+
		"END\n",
		task.NumChannels,
		int(task.DurationSec/(task.SamplingTime/1000.0)),
		task.TelescopeID,
		task.SourceName,
		float64(task.ObsTime.Unix())/86400.0+40587.0,
		task.FrequencyMHz,
		task.BandwidthMHz,
		task.SamplingTime/1000.0,
		task.DurationSec,
	)

	padding := (2880 - len(header)%2880) % 2880
	for i := 0; i < padding; i++ {
		header += " "
	}

	return []byte(header)
}

func getProgressForStatus(status models.TaskStatus) float64 {
	switch status {
	case models.TaskStatusPending:
		return 0.0
	case models.TaskStatusQueued:
		return 0.1
	case models.TaskStatusRunning:
		return 0.5
	case models.TaskStatusCompleted:
		return 1.0
	case models.TaskStatusFailed:
		return 0.0
	default:
		return 0.0
	}
}
