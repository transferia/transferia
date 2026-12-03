package mongo

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/transferia/transferia/library/go/core/xerrors"
	"github.com/transferia/transferia/pkg/abstract"
	"github.com/transferia/transferia/pkg/providers/mongo/metrics"
	"github.com/transferia/transferia/pkg/util"
	"go.mongodb.org/mongo-driver/bson"
	mongo_driver "go.mongodb.org/mongo-driver/mongo"
	mongo_options "go.mongodb.org/mongo-driver/mongo/options"
	"go.ytsaurus.tech/library/go/core/log"
)

// namespaceOnlyWatcher subscribes for changes in database
// this is a default watcher (old behaviour)
type databaseFullDocumentWatcher struct {
	logger        log.Logger
	database      *mongo_driver.Database
	changeStream  *mongo_driver.ChangeStream
	cursorMetrics metrics.CursorCheck
}

// patchEventTypes are the events of a stream opened with showExpandedEvents which it would deliver without the
// option as well. The option is needed for disambiguatedPaths only.
var patchEventTypes = bson.A{
	OperationTypeInsert, OperationTypeUpdate, OperationTypeReplace, OperationTypeDelete,
	OperationTypeDrop, OperationTypeRename, OperationTypeDropDatabase, OperationTypeInvalidate,
}

func (f *databaseFullDocumentWatcher) GetResumeToken() bson.Raw {
	return f.changeStream.ResumeToken()
}

func (f *databaseFullDocumentWatcher) Close(ctx context.Context) {
	f.cursorMetrics.Close()
	if f.changeStream != nil {
		if err := f.changeStream.Close(ctx); err != nil {
			f.logger.Warn("Cannot close change stream", log.String("database", f.database.Name()), log.Error(err))
		}
	}
}

func (f *databaseFullDocumentWatcher) Watch(ctx context.Context, pusher changeEventPusher, _ metrics.CursorCheck) error {
	changeStreamMetrics := f.cursorMetrics.ChangeStream(f.changeStream)
	for changeStreamMetrics.Next(ctx) {
		var chgEvent ChangeEvent
		st := time.Now()
		if err := f.changeStream.Decode(&chgEvent); err != nil {
			return xerrors.Errorf("Cannot decode change keyEvent: %w", err)
		}
		decodeTime := time.Since(st)

		// NOTE: if we don't handle the invalidate keyEvent, MongoDB driver stucks in an infinite loop inside changeStream.Next()
		if chgEvent.OperationType == OperationTypeInvalidate {
			return xerrors.Errorf(
				"Invalidate keyEvent on full document change stream for database %s: %v",
				f.database.Name(),
				chgEvent,
			)
		}

		if chgEvent.OperationType == OperationTypeUpdate && chgEvent.UpdateDescription != nil &&
			chgEvent.UpdateDescription.HasDottedFieldName() {
			found, err := f.lookupFullDocument(ctx, &chgEvent)
			if err != nil {
				return xerrors.Errorf("cannot look up a document updated at a field with a dot in its name: %w", err)
			}
			if !found {
				continue // deleted since, the delete event is ahead
			}
		}

		if err := pusher(ctx, &changeEvent{
			event:      &chgEvent,
			size:       len(f.changeStream.Current),
			decodeTime: decodeTime,
		}); err != nil {
			return xerrors.Errorf("change keyEvent pusher error : %w", err)
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	if f.changeStream.Err() == nil {
		return xerrors.New(fmt.Sprintf("Premature end of full document change stream for database %s", f.database.Name()))
	}

	return xerrors.Errorf("full document change stream for database %s: %w", f.database.Name(), f.changeStream.Err())
}

// lookupFullDocument turns an update event into one carrying the current document instead of the description.
func (f *databaseFullDocumentWatcher) lookupFullDocument(ctx context.Context, event *ChangeEvent) (bool, error) {
	collection := f.database.Collection(event.Namespace.Collection)
	documents, err := findCurrentDocuments(ctx, collection, []interface{}{event.DocumentKey.ID}, event.ClusterTime)
	if err != nil {
		return false, xerrors.Errorf("cannot find the document in %s: %w", event.Namespace.GetFullName(), err)
	}
	if len(documents) == 0 {
		return false, nil
	}
	event.FullDocument = documents[0]
	event.UpdateDescription = nil
	return true, nil
}

func (s *mongoSource) pipelineToJSON(pipeline mongo_driver.Pipeline) string {
	canonical := true
	escapeHTML := false
	pipes := make([]string, len(pipeline))
	for i, bsonDValue := range pipeline {
		data, err := bson.MarshalExtJSON(bsonDValue, canonical, escapeHTML)
		if err != nil {
			s.logger.Warnf("Cannot marshal BSON value to JSON: %v", err)
			return ""
		}
		pipes[i] = string(data)
	}
	return fmt.Sprintf("[%v]", strings.Join(pipes, ", "))
}

func (s *mongoSource) toJSON(bsonValue interface{}) string {
	canonical := true
	escapeHTML := false
	data, err := bson.MarshalExtJSON(bsonValue, canonical, escapeHTML)
	if err != nil {
		s.logger.Warnf("Cannot marshal BSON value to JSON: %v", err)
		return ""
	}
	return string(data)
}

// NewDatabaseFullDocumentWatcher opens the change stream of a database delivering update events either with the
// document (MongoReplicationSourcePerDatabaseFullDocument) or with the description of the update
// (MongoReplicationSourcePerDatabaseUpdateDocument). With expandedEvents the description tells dotted field names
// apart, see UpdateDescription.DisambiguatedPaths.
func NewDatabaseFullDocumentWatcher(
	s *mongoSource,
	dbPu ParallelizationUnitDatabase,
	rs MongoReplicationSource,
	expandedEvents bool,
) (*databaseFullDocumentWatcher, error) {
	rollbacks := util.Rollbacks{}
	defer rollbacks.Do()

	dbName := dbPu.UnitDatabase
	db, err := s.makeDatabaseConnection(dbName)
	if err != nil {
		return nil, xerrors.Errorf("cannot connect to database: %w", err)
	}

	// Build pipeline filter for full document mode
	pipeline, err := s.filter.BuildPipeline(db.Name())
	if err != nil {
		return nil, xerrors.Errorf("cannot build pipeline: %w", err)
	}
	pipelineProject := bson.D{
		{Key: "fullDocument._id", Value: 0},
	}
	if rs != MongoReplicationSourcePerDatabaseUpdateDocument {
		// our makeChangeItem in source.go does not use update description, although it is the most probable reason of BSONObjTooLarge
		pipelineProject = append(pipelineProject, bson.E{Key: "updateDescription", Value: 0})
	}
	if expandedEvents {
		operationTypes := bson.D{{Key: "$in", Value: patchEventTypes}}
		pipeline = append(pipeline, bson.D{
			{Key: "$match", Value: bson.D{{Key: "operationType", Value: operationTypes}}},
		})
	}
	pipeline = append(pipeline, bson.D{
		// experimental: remove fullDocument._id from full document for space optimization
		// key is available as documentKey._id as alternative
		{Key: "$project", Value: pipelineProject},
	})

	// Build change stream options for full document mode
	opts := &mongo_options.ChangeStreamOptions{}
	if rs == MongoReplicationSourcePerDatabaseFullDocument {
		opts.SetFullDocument(mongo_options.UpdateLookup) // creates FullDocument field in change stream
	} else {
		opts.SetFullDocument(mongo_options.Default)
	}
	if expandedEvents {
		opts.SetShowExpandedEvents(true)
	}

	ts, err := dbPu.GetClusterTime(s.ctx, s.client)
	if err != nil {
		return nil, xerrors.Errorf("cannot get cluster time: %w", err)
	}
	if ts.IsZero() {
		s.logger.Info("Saved replication timestamp is zero, replication will proceed from the current time")
	} else {
		s.logger.Infof("Saved replication timestamp is %v", ts)
		opts.SetStartAtOperationTime(ts)
	}

	// create watcher
	s.logger.Info("Trying to watch database", log.String("database", dbName), log.String("pipeline", s.pipelineToJSON(pipeline)), log.String("options", s.toJSON(opts)))
	cs, err := db.Watch(s.ctx, pipeline, opts)
	rollbacks.Add(func() {
		if cs != nil {
			_ = cs.Close(s.ctx)
		}
	})
	if err != nil {
		if isFatalMongoCode(err) {
			err = abstract.NewFatalError(err)
		} else if expandedEvents {
			// Without the option dotted field names are not told apart, and a patch would corrupt such a field.
			s.logger.Warn("Cannot watch database with expanded events, falling back to full documents",
				log.String("database", dbName), log.Error(err))
			return NewDatabaseFullDocumentWatcher(s, dbPu, MongoReplicationSourcePerDatabaseFullDocument, false)
		}
		return nil, xerrors.Errorf("Cannot watch database %s: %w", dbName, err)
	}
	if db == nil {
		return nil, xerrors.New("Mongo driver opened nil database object without error")
	}
	s.logger.Infof("Change stream for %s is open", dbName)

	cursorMetrics := metrics.RegisterCursor(s.metrics.SourceChecks(), dbName)
	cursorMetrics.RecordFind()
	rollbacks.Cancel()
	return &databaseFullDocumentWatcher{
		logger:        s.logger,
		database:      db,
		changeStream:  cs,
		cursorMetrics: cursorMetrics,
	}, nil
}
