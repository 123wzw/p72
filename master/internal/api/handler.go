package api

import (
	"encoding/json"
	"io"
	"net/http"
	"pulsar-master/internal/models"
	"pulsar-master/internal/task"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

type Handler struct {
	taskMgr *task.Manager
	logger  *zap.Logger
}

func NewHandler(taskMgr *task.Manager, logger *zap.Logger) *Handler {
	return &Handler{
		taskMgr: taskMgr,
		logger:  logger,
	}
}

func (h *Handler) SubmitTask(c *gin.Context) {
	contentType := c.GetHeader("Content-Type")

	if contentType != "" && (contentType[:19] == "multipart/form-data") {
		h.SubmitTaskWithFITS(c)
		return
	}

	var req models.SubmitTaskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.logger.Error("Invalid request body", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	task, err := h.taskMgr.SubmitTask(c.Request.Context(), &req)
	if err != nil {
		h.logger.Error("Failed to submit task", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	h.logger.Info("Task submitted successfully (simulated mode)",
		zap.String("task_id", task.TaskID),
		zap.String("telescope_id", task.TelescopeID),
	)

	c.JSON(http.StatusAccepted, task)
}

func (h *Handler) SubmitTaskWithFITS(c *gin.Context) {
	metadata := c.PostForm("metadata")
	if metadata == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "metadata field is required"})
		return
	}

	var req models.SubmitTaskRequest
	if err := json.Unmarshal([]byte(metadata), &req); err != nil {
		h.logger.Error("Invalid metadata JSON", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid metadata: " + err.Error()})
		return
	}

	file, _, err := c.Request.FormFile("fits_file")
	if err != nil {
		h.logger.Error("Failed to get FITS file", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": "Failed to get FITS file: " + err.Error()})
		return
	}
	defer file.Close()

	fitsData, err := io.ReadAll(file)
	if err != nil {
		h.logger.Error("Failed to read FITS file", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to read FITS file"})
		return
	}

	h.logger.Info("Processing FITS upload",
		zap.String("filename", c.PostForm("filename")),
		zap.Int("size_bytes", len(fitsData)),
	)

	task, err := h.taskMgr.SubmitTaskWithFITS(c.Request.Context(), &req, fitsData)
	if err != nil {
		h.logger.Error("Failed to submit task with FITS", zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	h.logger.Info("Task submitted successfully with FITS data",
		zap.String("task_id", task.TaskID),
		zap.String("telescope_id", task.TelescopeID),
		zap.Int("fits_size_mb", len(fitsData)/1024/1024),
	)

	c.JSON(http.StatusAccepted, task)
}

func (h *Handler) GetTask(c *gin.Context) {
	taskID := c.Param("task_id")

	task, exists := h.taskMgr.GetTask(taskID)
	if !exists {
		c.JSON(http.StatusNotFound, gin.H{"error": "Task not found"})
		return
	}

	c.JSON(http.StatusOK, task)
}

func (h *Handler) ListTasks(c *gin.Context) {
	telescopeID := c.Query("telescope_id")

	tasks := h.taskMgr.ListTasks(telescopeID)
	c.JSON(http.StatusOK, gin.H{"tasks": tasks, "count": len(tasks)})
}

func (h *Handler) GetTaskProgress(c *gin.Context) {
	taskID := c.Param("task_id")

	progress, err := h.taskMgr.GetTaskProgress(c.Request.Context(), taskID)
	if err != nil {
		h.logger.Error("Failed to get task progress", zap.String("task_id", taskID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, progress)
}

func (h *Handler) GetTaskResult(c *gin.Context) {
	taskID := c.Param("task_id")

	result, err := h.taskMgr.GetTaskResult(c.Request.Context(), taskID)
	if err != nil {
		h.logger.Error("Failed to get task result", zap.String("task_id", taskID), zap.Error(err))
		c.JSON(http.StatusNotFound, gin.H{"error": "Result not found or task not completed"})
		return
	}

	c.JSON(http.StatusOK, result)
}

func (h *Handler) DownloadFile(c *gin.Context) {
	taskID := c.Param("task_id")
	fileType := c.Param("file_type")

	url, err := h.taskMgr.GetDownloadURL(c.Request.Context(), taskID, fileType)
	if err != nil {
		h.logger.Error("Failed to generate download URL",
			zap.String("task_id", taskID),
			zap.String("file_type", fileType),
			zap.Error(err),
		)
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"download_url": url,
		"expires_in":   "7 days",
	})
}

func (h *Handler) HealthCheck(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"status":  "ok",
		"service": "pulsar-master",
	})
}

func (h *Handler) GetGridData(c *gin.Context) {
	taskID := c.Param("task_id")

	gridData, err := h.taskMgr.GetGridData(c.Request.Context(), taskID)
	if err != nil {
		h.logger.Error("Failed to get grid data", zap.String("task_id", taskID), zap.Error(err))
		c.JSON(http.StatusNotFound, gin.H{"error": "Grid data not found"})
		return
	}

	c.JSON(http.StatusOK, gridData)
}

func (h *Handler) RefineCandidates(c *gin.Context) {
	taskID := c.Param("task_id")

	var req task.RefineRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		h.logger.Error("Invalid refine request", zap.Error(err))
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	result, err := h.taskMgr.RefineCandidates(c.Request.Context(), taskID, &req)
	if err != nil {
		h.logger.Error("Failed to refine candidates", zap.String("task_id", taskID), zap.Error(err))
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, result)
}

func (h *Handler) GetCatalogStats(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"atnf_catalog_size": 20,
		"catalog_source": "ATNF Pulsar Catalog (embedded)",
		"period_range_ms": map[string]float64{
			"min":  1.558,
			"max":  544.65,
			"mean": 123.45,
		},
		"dm_range_pccm3": map[string]float64{
			"min":  2.64,
			"max":  158.5,
			"mean": 45.67,
		},
	})
}
