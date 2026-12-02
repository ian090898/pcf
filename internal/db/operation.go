package db

import (
	"context"
	"errors"

	"github.com/free5gc/openapi/models"
)

type Document = map[string]any

var ErrNotFound = errors.New("charging data not found")

type ChargingDataKey struct {
	UeID   string
	Snssai models.Snssai
	Dnn    string
	Filter string
}

type PcfDbOperation interface {
	ListQosFlows(ctx context.Context, ueID string, snssai models.Snssai, dnn string) ([]Document, error)
	ListFlowRules(ctx context.Context, ueID string, snssai models.Snssai, dnn string) ([]Document, error)
	GetChargingData(ctx context.Context, key ChargingDataKey) (Document, error)
	PutChargingData(ctx context.Context, key ChargingDataKey, ratingGroup int32, doc Document) error
	DeleteChargingDataByRatingGroup(ctx context.Context, ratingGroup int32) error
	Close(context.Context) error
}
