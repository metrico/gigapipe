package router

import (
	"net/http"

	controllerv1 "github.com/metrico/qryn/v5/reader/controller"
	"github.com/metrico/qryn/v5/reader/model"
	"github.com/metrico/qryn/v5/reader/service"
)

func RouteSelectPrometheusLabels(app *http.ServeMux, dataSession model.IDBRegistry) {
	ctrl := &controllerv1.PromQueryLabelsController{
		MetricLabelsService: service.NewMetricLabelsService(&model.ServiceData{Session: dataSession}),
	}
	app.HandleFunc("GET /api/v1/labels", ctrl.PromLabels)
	app.HandleFunc("POST /api/v1/labels", ctrl.PromLabels)
	app.HandleFunc("GET /api/v1/label/{name}/values", ctrl.LabelValues)
	app.HandleFunc("GET /api/v1/series", ctrl.Series)
	app.HandleFunc("POST /api/v1/series", ctrl.Series)
	app.HandleFunc("GET /api/v1/metadata", ctrl.Metadata)
	app.HandleFunc("GET /api/v1/query_exemplars", ctrl.QueryExemplars)
	app.HandleFunc("POST /api/v1/query_exemplars", ctrl.QueryExemplars)
	// /api/v1/rules is owned by the ruler module (recording rules), which
	// registers it when enabled.
}
