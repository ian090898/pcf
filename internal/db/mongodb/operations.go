package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/free5gc/openapi/models"
	"github.com/free5gc/pcf/internal/db"
	"github.com/free5gc/pcf/internal/util"
)

const (
	qosCollection  = "policyData.ues.qosFlow"
	flowCollection = "policyData.ues.flowRule"
)

func policyFilter(ueID string, snssai models.Snssai, dnn string) bson.D {
	return bson.D{
		{Key: "ueId", Value: ueID},
		{Key: "snssai", Value: util.SnssaiModelsToHex(snssai)},
		{Key: "dnn", Value: dnn},
	}
}

func (s *store) ListQosFlows(
	ctx context.Context, ueID string, snssai models.Snssai, dnn string,
) ([]db.Document, error) {
	return s.list(ctx, qosCollection, policyFilter(ueID, snssai, dnn))
}

func (s *store) ListFlowRules(
	ctx context.Context, ueID string, snssai models.Snssai, dnn string,
) ([]db.Document, error) {
	return s.list(ctx, flowCollection, policyFilter(ueID, snssai, dnn))
}

func (s *store) list(ctx context.Context, collection string, filter bson.D) ([]db.Document, error) {
	cursor, err := s.database.Collection(collection).Find(ctx, filter, options.Find().SetCollation(ignoreCase))
	if err != nil {
		return nil, err
	}
	var docs []db.Document
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	for _, doc := range docs {
		delete(doc, "_id")
		for _, field := range []string{"precedence", "qosRef", "5qi"} {
			switch value := doc[field].(type) {
			case int32:
				doc[field] = float64(value)
			case int64:
				doc[field] = float64(value)
			}
		}
	}
	return docs, nil
}

func chargingFilter(key db.ChargingDataKey) bson.D {
	return append(policyFilter(key.UeID, key.Snssai, key.Dnn), bson.E{Key: "filter", Value: key.Filter})
}

func (s *store) GetChargingData(ctx context.Context, key db.ChargingDataKey) (db.Document, error) {
	filter := append(chargingFilter(key), bson.E{Key: "ratingGroup", Value: nil})
	opts := options.FindOne().SetCollation(ignoreCase)
	return readDocument(s.database.Collection(chargingCollection).FindOne(ctx, filter, opts))
}

func (s *store) PutChargingData(ctx context.Context, key db.ChargingDataKey, ratingGroup int32, doc db.Document) error {
	filter := append(chargingFilter(key), bson.E{Key: "ratingGroup", Value: ratingGroup})
	clone := make(db.Document, len(doc)+6)
	for name, value := range doc {
		clone[name] = value
	}
	for _, field := range filter {
		if _, present := clone[field.Key]; !present || field.Key == "ratingGroup" {
			clone[field.Key] = field.Value
		}
	}
	// A stable insert ID makes concurrent retries safe without adding a query index.
	identity, err := json.Marshal([]any{
		strings.ToLower(key.UeID), strings.ToLower(util.SnssaiModelsToHex(key.Snssai)),
		strings.ToLower(key.Dnn), strings.ToLower(key.Filter), ratingGroup,
	})
	if err != nil {
		return err
	}
	clone["_id"] = fmt.Sprintf("pcf:%x", sha256.Sum256(identity))
	collection := s.database.Collection(chargingCollection)
	update := bson.M{"$setOnInsert": clone}
	_, err = collection.UpdateOne(ctx, filter, update, options.Update().SetUpsert(true).SetCollation(ignoreCase))
	if mongo.IsDuplicateKeyError(err) {
		// A concurrent insert for this identity can satisfy the same request.
		result, readErr := collection.UpdateOne(ctx, filter, update, options.Update().SetCollation(ignoreCase))
		if readErr == nil && result.MatchedCount == 1 {
			return nil
		}
	}
	return err
}

func (s *store) DeleteChargingDataByRatingGroup(ctx context.Context, ratingGroup int32) error {
	_, err := s.database.Collection(chargingCollection).DeleteMany(ctx, bson.M{"ratingGroup": ratingGroup})
	return err
}

func (s *store) ensureIndexes(ctx context.Context) error {
	keys := bson.D{{Key: "ueId", Value: 1}, {Key: "snssai", Value: 1}, {Key: "dnn", Value: 1}}
	for _, collection := range []string{qosCollection, flowCollection} {
		if _, err := s.database.Collection(collection).Indexes().CreateOne(ctx, index(keys, ignoreCase)); err != nil {
			return err
		}
	}
	keys = append(keys, bson.E{Key: "filter", Value: 1}, bson.E{Key: "ratingGroup", Value: 1})
	_, err := s.database.Collection(chargingCollection).Indexes().CreateMany(ctx, []mongo.IndexModel{
		index(keys, ignoreCase),
		{Keys: bson.D{{Key: "ratingGroup", Value: 1}}},
	})
	return err
}
