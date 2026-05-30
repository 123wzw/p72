package api

import (
	"github.com/gin-gonic/gin"
)

func SetupRouter(handler *Handler, staticPath string) *gin.Engine {
	r := gin.Default()

	r.Use(func(c *gin.Context) {
		c.Writer.Header().Set("Access-Control-Allow-Origin", "*")
		c.Writer.Header().Set("Access-Control-Allow-Methods", "GET, POST, PUT, DELETE, OPTIONS")
		c.Writer.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization")
		if c.Request.Method == "OPTIONS" {
			c.AbortWithStatus(204)
			return
		}
		c.Next()
	})

	r.StaticFile("/", staticPath+"/index.html")
	r.Static("/static", staticPath)

	api := r.Group("/api/v1")
	{
		api.GET("/health", handler.HealthCheck)
		api.GET("/catalog/stats", handler.GetCatalogStats)

		tasks := api.Group("/tasks")
		{
			tasks.POST("", handler.SubmitTask)
			tasks.GET("", handler.ListTasks)
			tasks.GET("/:task_id", handler.GetTask)
			tasks.GET("/:task_id/progress", handler.GetTaskProgress)
			tasks.GET("/:task_id/result", handler.GetTaskResult)
			tasks.GET("/:task_id/grid", handler.GetGridData)
			tasks.POST("/:task_id/refine", handler.RefineCandidates)
			tasks.GET("/:task_id/download/:file_type", handler.DownloadFile)
		}
	}

	return r
}
