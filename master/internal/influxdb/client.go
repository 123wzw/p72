package influxdb

import (
	"context"
	"pulsar-master/internal/config"
	"pulsar-master/internal/models"
	"time"

	influxdb2 "github.com/influxdata/influxdb-client-go/v2"
	"github.com/influxdata/influxdb-client-go/v2/api/write"
	"go.uber.org/zap"
)

type Client struct {
	client influxdb2.Client
	org    string
	bucket string
	logger *zap.Logger
}

func NewClient(cfg *config.Config, logger *zap.Logger) (*Client, error) {
	client := influxdb2.NewClient(cfg.InfluxDBURL, cfg.InfluxDBToken)
	return &Client{
		client: client,
		org:    cfg.InfluxDBOrg,
		bucket: cfg.InfluxDBBucket,
		logger: logger,
	}, nil
}

func (c *Client) WriteTaskProgress(ctx context.Context, taskID string, status models.TaskStatus, progress float64, message string) error {
	writeAPI := c.client.WriteAPIBlocking(c.org, c.bucket)

	point := influxdb2.NewPointWithMeasurement("task_progress").
		AddTag("task_id", taskID).
		AddField("status", string(status)).
		AddField("progress", progress).
		AddField("message", message).
		SetTime(time.Now())

	if err := writeAPI.WritePoint(ctx, point); err != nil {
		c.logger.Error("Failed to write task progress",
			zap.String("task_id", taskID),
			zap.Error(err),
		)
		return err
	}

	return nil
}

func (c *Client) WriteCandidate(ctx context.Context, candidate *models.PulsarCandidate) error {
	writeAPI := c.client.WriteAPIBlocking(c.org, c.bucket)

	point := influxdb2.NewPointWithMeasurement("pulsar_candidate").
		AddTag("task_id", candidate.TaskID).
		AddTag("telescope_id", candidate.TelescopeID).
		AddTag("source_name", candidate.SourceName).
		AddField("period_ms", candidate.Period).
		AddField("dm_pccm3", candidate.DM).
		AddField("snr", candidate.SNR).
		AddField("width_ms", candidate.Width).
		AddField("chisq", candidate.Chisq).
		SetTime(candidate.DetectionTime)

	if err := writeAPI.WritePoint(ctx, point); err != nil {
		c.logger.Error("Failed to write candidate",
			zap.String("task_id", candidate.TaskID),
			zap.Error(err),
		)
		return err
	}

	c.logger.Info("Candidate written to InfluxDB",
		zap.String("task_id", candidate.TaskID),
		zap.Float64("dm", candidate.DM),
		zap.Float64("period", candidate.Period),
		zap.Float64("snr", candidate.SNR),
	)

	return nil
}

func (c *Client) WriteFeatures(ctx context.Context, taskID string, telescopeID string, features map[string]float64) error {
	writeAPI := c.client.WriteAPIBlocking(c.org, c.bucket)

	tags := map[string]string{
		"task_id":      taskID,
		"telescope_id": telescopeID,
	}

	fields := make(map[string]interface{})
	for k, v := range features {
		fields[k] = v
	}

	point := write.NewPoint("signal_features", tags, fields, time.Now())

	if err := writeAPI.WritePoint(ctx, point); err != nil {
		c.logger.Error("Failed to write features",
			zap.String("task_id", taskID),
			zap.Error(err),
		)
		return err
	}

	return nil
}

func (c *Client) QueryTaskProgress(ctx context.Context, taskID string) (*models.TaskProgressResponse, error) {
	queryAPI := c.client.QueryAPI(c.org)

	fluxQuery := `
		from(bucket: "` + c.bucket + `")
			|> range(start: -7d)
			|> filter(fn: (r) => r._measurement == "task_progress" and r.task_id == "` + taskID + `")
			|> sort(columns: ["_time"], desc: true)
			|> limit(n: 1)
	`

	result, err := queryAPI.Query(ctx, fluxQuery)
	if err != nil {
		return nil, err
	}

	var progress *models.TaskProgressResponse
	for result.Next() {
		record := result.Record()
		progress = &models.TaskProgressResponse{
			TaskID:    taskID,
			Status:    models.TaskStatus(record.ValueByKey("status").(string)),
			Progress:  record.ValueByKey("progress").(float64),
			Message:   record.ValueByKey("message").(string),
			UpdatedAt: record.Time(),
		}
	}

	if result.Err() != nil {
		return nil, result.Err()
	}

	return progress, nil
}

func (c *Client) Close() {
	c.client.Close()
}
