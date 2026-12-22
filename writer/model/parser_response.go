package model

import "github.com/metrico/qryn/v5/writer/utils/helpers"

type ParserResponse struct {
	Error             error
	TimeSeriesRequest helpers.SizeGetter
	SamplesRequest    helpers.SizeGetter
	SpansAttrsRequest helpers.SizeGetter
	SpansRequest      helpers.SizeGetter
	ProfileRequest    helpers.SizeGetter

	MetricSamplesRequest   helpers.SizeGetter
	MetricSeriesRequest    helpers.SizeGetter
	MetricMetadataRequest  helpers.SizeGetter
	MetricExemplarsRequest helpers.SizeGetter

	// OnInserted, if set, runs once every insert of the request succeeded.
	OnInserted func()
}
